# 采购行换版后的仓配交货与签收归属服务

这是一个只依赖 Python 3.11 标准库的常驻 JSON/HTTP 服务，覆盖：

- 旧 `UNH/BGM` 与新 `msg_id/revision` 两种采购消息的幂等接收、冲突留存、乱序等待和 bundle 片段补齐；
- 采购行修订后的局部生效：未涉及行继续执行，作废/被承接行释放未移交备货；
- 按 `sku + grade + site` 占用实际可用托盘，以及 `group` 成组移交校验；
- 承运人移交事实、托盘身份、车号、时间和地点的持久保留；
- 原 `ASN_ref/notice_ref` 预告的 GET-before-POST 恢复：503、超时或重启后不新建/重发业务预告；
- 按托盘处理客户“同意撤销/改派”“拒绝撤销”和逐托盘签收；
- 只依据客户认可的 `succession` 余量及逐托盘确认/唯一属性匹配转移采购行，不凭相同数量自动归并；
- 签号 + 外部站点幂等，迟来回执归到发出时有效的预告；
- 仓库、采购/客户、车队各自的查询和操作入口；
- 月底按实际签收的采购行出账。

## 1. 运行本地联调

终端 A，启动题目自带的交换伙伴样例：

```bash
python3 exchange_peer.py --port 8090
```

终端 B，启动本服务：

```bash
python3 server.py --host 127.0.0.1 --port 8080 \
  --state runtime/delivery-state.json \
  --peer http://127.0.0.1:8090
```

启动时会幂等装入 `data/source_records.json`：登记托盘、接收 PO-8 修订、完成 RUN 组备货和 F18 移交、将 `ship-A15` 与 `cancel-A15` 放入出站队列。后台 worker 会先查回执、必要时用**完全相同的请求体**重送。

也可用模块方式启动：

```bash
python3 -m delivery_service --port 8080
```

运行全部测试：

```bash
python3 -m unittest discover -s tests -v
```

## 2. 本地 PO-8 场景的最终口径

与样例交换伙伴同步后：

| 托盘 | 事实 | 采购/核账行 |
| --- | --- | --- |
| `T01` | 客户拒绝撤销，随后以 `S198` 在 B1 签收；F18/V2 运输事实保留 | 留在旧行 `10` |
| `T02` | 客户受理撤销；`succession` 中 `10 -> 21 (B1/A)` 是唯一与托盘 grade/site 相符且有余量的承接边 | 可随 F18 原运输事实归入新行 `21` |
| `T03` | 未涉及的旧行 `11`，已随 F18 在途 | 继续归 `11` |
| `T08` | B3/A 可用托盘，修订后预留给新行 `22` | `22` |
| `T07` | 旧行 `60` 未移交，修订生效时释放，再按相同 AQ/B2 约定预留给 `65` | `65` |

`T02` 的旧预告 `A15` 在客户受理撤销后不再是该托盘的有效收货预告。服务保留 A15 和 F18 事实；如客户/业务确认需要新预告，可调用替代预告接口生成并通过交换伙伴发送新的 `notice_ref`。

## 3. 常用 HTTP 入口

服务根路径 `/` 返回入口索引，`/healthz` 返回持久化和冲突计数。

### 仓库

```bash
curl -s http://127.0.0.1:8080/api/warehouse/orders/PO-8 | python3 -m json.tool
curl -s http://127.0.0.1:8080/api/pallets | python3 -m json.tool
```

- `summary.open_to_prepare_qty`：当前新版采购行还可再备货的量；
- `summary.reserved_ready_qty`：已占用、待交车队的实际托盘；
- `summary.in_transit_qty`：已移交/在途托盘；
- `summary.unresolved_pallet_qty`：回执或改派去向未定的托盘；
- 每行的 `buckets` 分别给出 `reserved_ready`、`handed_in_transit`、`signed`、`cancel_pending`、`transferred_in/out` 等数量。

备货：

```bash
# 对允许拆送的行，可先登记本次实际承诺量；未登记时以采购数量为上限
curl -s -X POST http://127.0.0.1:8080/api/orders/PO-8/commit \
  -H 'Content-Type: application/json' \
  -d '{"line":"22","qty":1,"due_date":"2026-11-27T12:00:00+08:00"}'

# 自动按料号、grade、site 匹配并占用
curl -s -X POST http://127.0.0.1:8080/api/orders/PO-8/allocate \
  -H 'Content-Type: application/json' -d '{}'

# 只备实际承诺的数量，或指定实际托盘
curl -s -X POST http://127.0.0.1:8080/api/orders/PO-8/allocate \
  -H 'Content-Type: application/json' \
  -d '{"line":"22","qty":1}'

curl -s -X POST http://127.0.0.1:8080/api/allocate \
  -H 'Content-Type: application/json' \
  -d '{"order":"PO-8","line":"22","pallet_ids":["T08"]}'

curl -s -X POST http://127.0.0.1:8080/api/pallets/T07/release \
  -H 'Content-Type: application/json' -d '{"reason":"order_cancelled"}'
```

### 车队

```bash
curl -s http://127.0.0.1:8080/carrier/handoffs | python3 -m json.tool
```

移交必须引用已备货托盘；若采购行有非空 `group`，整组数量未备齐或组内已占用托盘未全部列入本次移交时会返回 409：

```bash
curl -s -X POST http://127.0.0.1:8080/api/handoffs \
  -H 'Content-Type: application/json' \
  -d '{
    "ref":"F18",
    "vehicle":"V2",
    "place":"B1",
    "when":"2026-11-26T14:50:00+08:00",
    "pallets":["T01","T02","T03"]
  }'
```

### 采购、客户与等待事项

```bash
curl -s http://127.0.0.1:8080/api/procurement/orders/PO-8 | python3 -m json.tool
curl -s http://127.0.0.1:8080/api/customer/orders/PO-8 | python3 -m json.tool
curl -s 'http://127.0.0.1:8080/api/notices/effective?order=PO-8' | python3 -m json.tool
curl -s 'http://127.0.0.1:8080/api/waits?order=PO-8' | python3 -m json.tool
```

等待状态会明确指出当前在等谁，例如：

- `awaiting_notice_receipt / customer_exchange`：原预告可能已被超时/503 受理，应查 `GET /receipts/{exchange_ref}`；
- `awaiting_cancellation_receipt`：等待客户拒绝撤销或同意撤销/改派；
- `awaiting_reassignment_destination`：有多条可承接行或无唯一匹配，需要客户逐托盘确认新行；
- `revision_not_effective`：bundle 缺片段或基准修订未到；
- `conflict / counterparty_confirmation`：相同身份内容冲突或签号站点冲突。

### 消息接入

统一入口可直接收原始旧/新格式，也可包一层 `{"format":"old","message":{...}}`。注意 `/api/messages` 一次接收一条消息；`data/source_records.json` 是资料集合，应由 bootstrap 装入，而不是整体 POST。

```bash
curl -s -X POST http://127.0.0.1:8080/api/messages \
  -H 'Content-Type: application/json' \
  -d '{
    "msg_id":"J-77",
    "order":"PO-8",
    "revision":2,
    "base_revision":1,
    "part":"successors",
    "bundle":"PO8-R2",
    "bundle_parts":["void","successors"],
    "lines":[{"line":"21","sku":"F812","grade":"A","site":"B1","qty":1}],
    "succession":[{"from":"10","to":"21","amount":1}]
  }'
```

### 交换、回执和改派

登记样例中的精确出站请求：

```bash
curl -s -X POST http://127.0.0.1:8080/api/exchanges \
  -H 'Content-Type: application/json' \
  -d '{"exchange_ref":"ship-A15","request":{"ASN_ref":"A15","site":"B1","pallets":["T01","T02","T03"]}}'

curl -s -X POST http://127.0.0.1:8080/api/exchanges/ship-A15/sync \
  -H 'Content-Type: application/json' -d '{}'
```

手工送入或补查回执：

```bash
curl -s -X POST http://127.0.0.1:8080/api/receipts/cancel-A15 \
  -H 'Content-Type: application/json' \
  -d '{
    "notice_ref":"A15",
    "site":"B1",
    "accepted_cancel":["T02"],
    "refused_cancel":["T01"],
    "signed":[{"signature":"S198","pallet":"T01","at":"2026-11-27T08:10:00+08:00"}]
  }'
```

客户明确指定托盘改派目标时：

```bash
curl -s -X POST http://127.0.0.1:8080/api/transfers/confirm \
  -H 'Content-Type: application/json' \
  -d '{"pallet":"T02","to_line":"21","customer_confirmed":true}'
```

在撤销已受理且托盘已改派后，才能创建替代预告：

```bash
curl -s -X POST http://127.0.0.1:8080/api/notices \
  -H 'Content-Type: application/json' \
  -d '{
    "notice_ref":"A15-R21",
    "exchange_ref":"ship-A15-R21",
    "protocol":"new",
    "replacement":true,
    "pallets":["T02"]
  }'
```

### 月底签收归属

```bash
curl -s 'http://127.0.0.1:8080/api/reports/settlement?month=2026-11' \
  | python3 -m json.tool
```

返回中包含每个签号对应的托盘、订单、最终核账行、原采购行、原预告、原移交事实和签收时间；`by_purchase_line` 是按采购行汇总的实际签收量。

## 4. Python API

HTTP 层只是薄适配，测试和批处理可直接使用：

```python
from delivery_service import DeliveryService
from delivery_service.bootstrap import bootstrap_source_records
import json

service = DeliveryService("runtime/delivery-state.json",
                          peer_url="http://127.0.0.1:8090")
data = json.load(open("data/source_records.json", encoding="utf-8"))
bootstrap_source_records(service, data)

service.sync_all_exchanges()
print(service.warehouse_view("PO-8"))
print(service.procurement_view("PO-8"))
print(service.carrier_view())
print(service.settlement_report("2026-11"))
```

常用方法：`ingest_message`、`allocate`、`auto_allocate`、`release_pallet`、`record_handoff`、`queue_exchange`、`sync_exchange`、`apply_receipt`、`confirm_reassignment`、`register_signature`、`warehouse_view`、`procurement_view`、`customer_view`、`carrier_view`、`effective_notices`、`waits`、`settlement_report`。

## 5. 关键一致性规则

1. **消息身份**：相同 `UNH`/`msg_id` 加相同内容为重送；同身份不同内容进入 open conflict，不覆盖原内容。
2. **逻辑修订**：同一 `order#revision` 下的 old/new 片段和 `bundle/part` 合并为一个修订；`bundle_parts` 未齐或 base revision 未生效时保持 `incomplete/awaiting_base`，但不丢弃。
3. **局部修订**：只作废/承接消息中 `cancel` 或 `succession.from` 指出的采购行，其他行继续有效。
4. **库存匹配**：托盘必须实际 `available`，且 `sku/grade/site` 与采购行完全一致；未移交取消只释放 `reserved` 托盘。
5. **成组移交**：非空 `group` 的有效行必须整组备齐并整组进入移交记录；已移交托盘永不被本地“释放”。
6. **交换恢复**：同步前先 `GET /receipts/{exchange_ref}`；只有对端明确 404 才 POST 原请求。503、超时、连接不确定都持久化为 `unknown`，重启后继续查同一引用。
7. **预告唯一性**：未确认撤销或回执未查清的托盘不能进入新预告。客户拒绝撤销后，原 A15 仍是唯一收货预告。
8. **采购行转移**：必须存在客户认可的 `succession` 边且未超过 `amount`；若多个目标都满足或没有唯一 grade/site 匹配，等待客户逐托盘确认，不仅凭数量相同归并。
9. **签收幂等**：业务唯一键是 `(signature, site)`。重放不增加收货量；同签号不同站点或托盘会记录冲突并等待对方核对。
10. **重启安全**：所有状态原子写入 JSON 文件；未查清的 exchange/notice/pallet 状态重启后仍是 unknown/blocked，不会重新变成可预告库存。
