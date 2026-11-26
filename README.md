# 采购行换版后的仓配交货与签收归属

《采购消息交换格式》说明对接方已有的资料字段及业务口径。`data/source_records.json` 保存可供本地使用的合成记录，无真实机构数据和凭据。
使用 Python 3.11，资料读取、联调及测试只用标准库。用 `python3 -m json.tool data/source_records.json` 查阅本地交换记录。

合作方交换样例由 `python3 exchange_peer.py --port 8090` 在本机启动。提交 `POST /exchange/{引用}` 时使用交换记录中对应的请求 JSON，可通过 `GET /receipts/{引用}` 查看该接收方记录。服务重启会清除本次联调的接收记录。

在项目根目录运行 `python3 -m unittest discover -s tests -v` 检查合成资料的关联关系及已有的联调行为。
