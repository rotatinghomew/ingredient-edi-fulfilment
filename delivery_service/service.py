"""Core order-delivery domain service.

The service is intentionally framework-free: HTTP and CLI layers adapt to this
class.  All state transitions are persisted through :class:`JsonStore`.
"""
from __future__ import annotations

import copy
import hashlib
import json
from datetime import datetime, timezone
from typing import Any, Callable, Iterable

from .errors import (
    ConflictError,
    DeliveryError,
    NotFoundError,
    StateConflictError,
    ValidationError,
)
from .store import JsonStore


def canonical_hash(payload: Any) -> str:
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def line_key(order: str, line: str) -> str:
    return f"{order}/{line}"


class DeliveryService:
    def __init__(
        self,
        store: JsonStore | str | None = None,
        *,
        peer_url: str | None = None,
        clock: Callable[[], str] | None = None,
        transport: Any | None = None,
    ) -> None:
        if isinstance(store, JsonStore):
            self.store = store
        else:
            self.store = JsonStore(store)
        if peer_url is not None:
            self.store.state["config"]["peer_url"] = peer_url.rstrip("/")
        self.clock = clock or (lambda: datetime.now(timezone.utc).isoformat())
        # transport is injectable for tests; exchange.py provides HTTP default.
        self.transport = transport

    # ------------------------------------------------------------------ basics
    @property
    def state(self) -> dict[str, Any]:
        return self.store.state

    def now(self) -> str:
        return self.clock()

    def save(self) -> None:
        self.store.save()

    def _event(self, event_type: str, **details: Any) -> None:
        event = {"at": self.now(), "type": event_type, **details}
        self.state["events"].append(event)
        # Keep the event document useful but bounded.
        if len(self.state["events"]) > 5000:
            self.state["events"] = self.state["events"][-5000:]

    def _conflict(
        self,
        conflict_key: str,
        message: str,
        details: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        for item in self.state["conflicts"]:
            if item.get("conflict_key") == conflict_key and item.get("status") == "open":
                return item
        item = {
            "id": f"CONF-{len(self.state['conflicts']) + 1}",
            "conflict_key": conflict_key,
            "status": "open",
            "at": self.now(),
            "message": message,
            "details": details or {},
        }
        self.state["conflicts"].append(item)
        self._event("conflict_recorded", conflict_id=item["id"], key=conflict_key)
        return item

    def resolve_conflict(self, conflict_id: str, resolution: str) -> dict[str, Any]:
        with self.store.lock:
            for item in self.state["conflicts"]:
                if item["id"] == conflict_id:
                    item["status"] = "resolved"
                    item["resolved_at"] = self.now()
                    item["resolution"] = resolution
                    self.save()
                    return item
            raise NotFoundError("未找到冲突记录", details={"conflict_id": conflict_id})

    def health(self) -> dict[str, Any]:
        return {
            "status": "ok",
            "at": self.now(),
            "persistent": self.store.path is not None,
            "state_path": str(self.store.path) if self.store.path else None,
            "peer_url": self.state["config"].get("peer_url") or "",
            "counts": {
                "orders": len(self.state["orders"]),
                "pallets": len(self.state["pallets"]),
                "exchanges": len(self.state["exchanges"]),
                "open_conflicts": sum(
                    1 for x in self.state["conflicts"] if x.get("status") == "open"
                ),
            },
        }

    # ------------------------------------------------------------ messages API
    def ingest_message(
        self,
        payload: dict[str, Any],
        *,
        message_format: str | None = None,
        sender: str = "DEFAULT",
    ) -> dict[str, Any]:
        """Accept an old UNH/BGM or new msg_id/revision message.

        Redelivery of the same identity with identical content is idempotent.
        The same identity with different content is recorded as a conflict.
        """
        with self.store.lock:
            fmt = message_format or self._detect_format(payload)
            if fmt == "old":
                identity = str(payload.get("UNH", ""))
                if not identity:
                    raise ValidationError("旧格式消息缺少 UNH")
                key = f"old:{sender}:{identity}"
                order, revision, base = self._old_revision_identity(payload)
            elif fmt == "new":
                identity = str(payload.get("msg_id", ""))
                if not identity:
                    raise ValidationError("新格式消息缺少 msg_id")
                key = f"new:{sender}:{identity}"
                order = str(payload.get("order", ""))
                revision = int(payload.get("revision"))
                base = payload.get("base_revision")
                base = int(base) if base is not None else None
            else:
                raise ValidationError(f"不支持的消息格式: {fmt}")
            rev_key = f"{order}#{revision}"

            if not order:
                raise ValidationError("消息缺少订单号")
            content_hash = canonical_hash(payload)
            existing = self.state["messages"].get(key)
            if existing:
                if existing["content_hash"] != content_hash:
                    conflict = self._conflict(
                        f"message-identity:{key}",
                        "同一消息身份收到不同业务内容，需对方确认",
                        {
                            "message_key": key,
                            "stored_hash": existing["content_hash"],
                            "received_hash": content_hash,
                        },
                    )
                    self.save()
                    raise ConflictError(
                        "消息身份冲突：相同 UNH/msg_id 对应不同内容",
                        details={"message_key": key, "conflict": conflict},
                    )
                result = {"duplicate": True, "message_key": key, "revision_active": None}
            else:
                record = {
                    "message_key": key,
                    "format": fmt,
                    "sender": sender,
                    "identity": identity,
                    "order": order,
                    "revision": revision,
                    "base_revision": base,
                    "content": copy.deepcopy(payload),
                    "content_hash": content_hash,
                    "received_at": self.now(),
                }
                self.state["messages"][key] = record
                self._event(
                    "message_received",
                    message_key=key,
                    order=order,
                    revision=revision,
                    format=fmt,
                )
                self._register_revision_source(record, payload)
                result = {"duplicate": False, "message_key": key}

            activated = self._activate_ready_revisions(order)
            if (
                not result["duplicate"]
                and revision not in activated
                and self.state["revisions"].get(rev_key, {}).get("status") == "active"
            ):
                # A late complementary fragment can arrive after a no-bundle
                # revision was already active. Apply only this new source;
                # all operations here are idempotent.
                self._apply_source_changes(record)
                self.reconcile_transfer_cases(order)
            result["activated_revisions"] = activated
            rev = self.state["revisions"].get(rev_key)
            result["revision_status"] = rev["status"] if rev else "unknown"
            self.save()
            return result

    @staticmethod
    def _detect_format(payload: dict[str, Any]) -> str:
        if "UNH" in payload or "BGM" in payload:
            return "old"
        if "msg_id" in payload:
            return "new"
        raise ValidationError("无法识别消息格式：需要 UNH/BGM 或 msg_id")

    @staticmethod
    def _old_revision_identity(payload: dict[str, Any]) -> tuple[str, int, int | None]:
        bgm = payload.get("BGM")
        if not (isinstance(bgm, list) and len(bgm) >= 2):
            raise ValidationError("旧格式 BGM 必须为 [订单号, 版本]")
        order = str(bgm[0])
        revision = int(bgm[1])
        base = payload.get("base")
        if base is None:
            base = max(0, revision - 1) if revision > 1 else 0
        return order, revision, int(base)

    def _register_revision_source(
        self, record: dict[str, Any], payload: dict[str, Any]
    ) -> None:
        order = record["order"]
        revision = record["revision"]
        base = record["base_revision"]
        rev_key = f"{order}#{revision}"
        rev = self.state["revisions"].get(rev_key)
        if rev is None:
            rev = {
                "key": rev_key,
                "order": order,
                "revision": revision,
                "base_revision": base or 0,
                "bundle": payload.get("bundle"),
                "required_parts": list(payload.get("bundle_parts") or []),
                "sources": [],
                "status": "staged",
                "missing_parts": [],
                "waiting_for_revision": None,
                "applied_at": None,
            }
            self.state["revisions"][rev_key] = rev
        else:
            if base is not None and int(rev.get("base_revision") or 0) != base:
                self._conflict(
                    f"revision-base:{rev_key}",
                    "同一逻辑修订声明了不一致的基准版本",
                    {"expected": rev.get("base_revision"), "received": base},
                )
            if payload.get("bundle") and rev.get("bundle") not in (None, payload["bundle"]):
                self._conflict(
                    f"revision-bundle:{rev_key}",
                    "同一逻辑修订关联了不同 bundle",
                    {"stored": rev.get("bundle"), "received": payload["bundle"]},
                )

        if record["message_key"] not in rev["sources"]:
            rev["sources"].append(record["message_key"])

        bundle_id = payload.get("bundle")
        if bundle_id:
            bundle = self.state["bundles"].get(bundle_id)
            part = payload.get("part")
            if not part:
                raise ValidationError("bundle 片段缺少 part", details={"bundle": bundle_id})
            if bundle is None:
                bundle = {
                    "bundle": bundle_id,
                    "order": order,
                    "revision": revision,
                    "required_parts": sorted(set(payload.get("bundle_parts") or [])),
                    "parts": {},
                    "status": "incomplete",
                }
                self.state["bundles"][bundle_id] = bundle
            else:
                if bundle["order"] != order or int(bundle["revision"]) != revision:
                    self._conflict(
                        f"bundle-identity:{bundle_id}",
                        "同一 bundle 被用于不同订单/修订",
                        {"stored": [bundle["order"], bundle["revision"]], "received": [order, revision]},
                    )
                for required in payload.get("bundle_parts") or []:
                    if required not in bundle["required_parts"]:
                        bundle["required_parts"].append(required)
                bundle["required_parts"].sort()

            old_key = bundle["parts"].get(part)
            if old_key and old_key != record["message_key"]:
                old_hash = self.state["messages"][old_key]["content_hash"]
                if old_hash != record["content_hash"]:
                    self._conflict(
                        f"bundle-part:{bundle_id}:{part}",
                        "同一 bundle 片段身份出现不同内容",
                        {"bundle": bundle_id, "part": part},
                    )
                    self.save()
                    raise ConflictError("bundle 片段冲突，需对方确认")
            bundle["parts"][part] = record["message_key"]
            rev["bundle"] = bundle_id

    def _bundle_complete(self, rev: dict[str, Any]) -> tuple[bool, list[str]]:
        bundle_id = rev.get("bundle")
        if not bundle_id:
            return True, []
        bundle = self.state["bundles"][bundle_id]
        required = bundle.get("required_parts") or []
        missing = [part for part in required if part not in bundle.get("parts", {})]
        bundle["status"] = "complete" if not missing else "incomplete"
        rev["missing_parts"] = missing
        return not missing, missing

    def _activate_ready_revisions(self, order: str) -> list[int]:
        activated: list[int] = []
        order_revs = [
            rev
            for rev in self.state["revisions"].values()
            if rev["order"] == order
            and rev["status"] in ("staged", "awaiting_base", "incomplete")
        ]
        for rev in sorted(order_revs, key=lambda x: int(x["revision"])):
            if rev["status"] == "active":
                continue
            complete, missing = self._bundle_complete(rev)
            if not complete:
                rev["status"] = "incomplete"
                rev["missing_parts"] = missing
                continue
            base = int(rev.get("base_revision") or 0)
            if base > 0:
                base_rev = self.state["revisions"].get(f"{order}#{base}")
                if not base_rev or base_rev.get("status") != "active":
                    rev["status"] = "awaiting_base"
                    rev["waiting_for_revision"] = f"{order}#{base}"
                    continue
            self._apply_revision(rev)
            activated.append(int(rev["revision"]))
        if activated:
            order_state = self._get_order(order, create=True)
            order_state["current_revision"] = max(
                int(x["revision"])
                for x in self.state["revisions"].values()
                if x["order"] == order and x.get("status") == "active"
            )
            self.reconcile_transfer_cases(order)
        return activated

    def _get_order(self, order: str, *, create: bool = False) -> dict[str, Any]:
        item = self.state["orders"].get(order)
        if item is None:
            if not create:
                raise NotFoundError("未找到订单", details={"order": order})
            item = {
                "order": order,
                "current_revision": 0,
                "lines": {},
                "line_versions": [],
                "successions": [],
            }
            self.state["orders"][order] = item
        return item

    def _apply_revision(self, rev: dict[str, Any]) -> None:
        order = rev["order"]
        revision = int(rev["revision"])
        self._get_order(order, create=True)

        for source_key in rev["sources"]:
            self._apply_source_changes(self.state["messages"][source_key])

        rev["status"] = "active"
        rev["applied_at"] = self.now()
        rev["missing_parts"] = []
        rev["waiting_for_revision"] = None
        self._event("revision_active", order=order, revision=revision)

    def _apply_source_changes(self, message: dict[str, Any]) -> None:
        order = message["order"]
        revision = int(message["revision"])
        order_state = self._get_order(order, create=True)
        payload = message["content"]
        fmt = message["format"]
        if fmt == "old":
            for raw_line in payload.get("LIN", []) or []:
                self._upsert_line(order_state, raw_line, revision)
            for line_id in payload.get("cancel", []) or []:
                self._void_line(order, order_state, str(line_id), revision)
        else:
            for raw_line in payload.get("lines", []) or []:
                normalized = dict(raw_line)
                # New format uses qty; internally retain QTY as canonical key.
                if "qty" in normalized:
                    normalized["QTY"] = normalized.pop("qty")
                self._upsert_line(order_state, normalized, revision)
            for index, edge in enumerate(payload.get("succession", []) or []):
                self._add_succession(order_state, edge, revision, index)
            # New-format partial revisions identify the replaced source group
            # through succession. They are not full-order replacements, so only
            # those source lines are superseded here.
            for from_line in {
                str(edge.get("from"))
                for edge in payload.get("succession", []) or []
                if edge.get("from") is not None
            }:
                self._void_line(order, order_state, from_line, revision)

    def _upsert_line(
        self, order_state: dict[str, Any], raw_line: dict[str, Any], revision: int
    ) -> None:
        line_id = str(raw_line.get("line", ""))
        if not line_id:
            raise ValidationError("采购行缺少 line")
        qty = int(raw_line.get("QTY", raw_line.get("qty", 0)))
        if qty < 0:
            raise ValidationError("采购行数量不能为负", details={"line": line_id})
        line = {
            "order": order_state["order"],
            "line": line_id,
            "sku": raw_line.get("sku"),
            "grade": raw_line.get("grade"),
            "site": raw_line.get("site"),
            "due_date": raw_line.get("due_date") or raw_line.get("when"),
            "qty": qty,
            "group": raw_line.get("group"),
            "status": "active",
            "introduced_revision": revision,
            "last_revision": revision,
            "attributes": {
                k: v
                for k, v in raw_line.items()
                if k not in {"line", "sku", "grade", "site", "QTY", "qty", "group", "due_date", "when"}
            },
        }
        old = order_state["lines"].get(line_id)
        if old:
            order_state["line_versions"].append(copy.deepcopy(old))
            line["introduced_revision"] = old.get("introduced_revision", revision)
        order_state["lines"][line_id] = line

    def _void_line(
        self, order: str, order_state: dict[str, Any], line_id: str, revision: int
    ) -> None:
        line = order_state["lines"].get(line_id)
        if line is None:
            # A cancellation may arrive before the restated/base line.  Preserve
            # the tombstone; a later LIN upsert must not make it active again
            # beyond the revision at which it was cancelled.
            line = {
                "order": order,
                "line": line_id,
                "status": "void",
                "qty": 0,
                "introduced_revision": revision,
            }
            order_state["lines"][line_id] = line
        else:
            line["status"] = "superseded"
            line["superseded_revision"] = revision
            line["last_revision"] = revision
        self._release_line_reservations(order, line_id, "revision_void")
        self._event("line_voided", order=order, line=line_id, revision=revision)

    def _add_succession(
        self,
        order_state: dict[str, Any],
        edge: dict[str, Any],
        revision: int,
        index: int,
    ) -> None:
        from_line = str(edge.get("from", ""))
        to_line = str(edge.get("to", ""))
        amount = int(edge.get("amount", 0))
        if not from_line or not to_line or amount <= 0:
            raise ValidationError("succession 边必须包含 from/to/正整数 amount")
        edge_id = f"edge-{order_state['order']}-r{revision}-{from_line}-{to_line}-{index}"
        if not any(x["edge_id"] == edge_id for x in order_state["successions"]):
            order_state["successions"].append(
                {
                    "edge_id": edge_id,
                    "order": order_state["order"],
                    "revision": revision,
                    "from_line": from_line,
                    "to_line": to_line,
                    "amount": amount,
                }
            )

    # ------------------------------------------------------------- pallets etc
    def add_pallet(
        self,
        pallet_id: str,
        *,
        sku: str,
        grade: str,
        site: str,
        **extra: Any,
    ) -> dict[str, Any]:
        with self.store.lock:
            if pallet_id in self.state["pallets"]:
                existing = self.state["pallets"][pallet_id]
                if (
                    existing.get("sku") != sku
                    or existing.get("grade") != grade
                    or existing.get("site") != site
                ):
                    raise ConflictError("托盘身份已存在但质量/到货点资料冲突")
                return existing
            pallet = {
                "id": pallet_id,
                "sku": sku,
                "grade": grade,
                "site": site,
                "status": "available",
                "order": None,
                "line": None,
                "origin_line": None,
                "billing_line": None,
                "notice_ref": None,
                "active_notice_ref": None,
                "cancel_state": None,
                "transfer_state": None,
                "handoff_ref": None,
                "handoff_vehicle": None,
                "handoff_at": None,
                "handoff_place": None,
                "transport_fact": None,
                "signature": None,
                "sign_site": None,
                "signed_at": None,
                "extra": extra,
            }
            self.state["pallets"][pallet_id] = pallet
            self._event("pallet_added", pallet=pallet_id, sku=sku, grade=grade, site=site)
            self.save()
            return pallet

    def _matching_pallets(
        self, order: str, line: dict[str, Any], limit: int
    ) -> list[dict[str, Any]]:
        candidates = []
        for pallet in self.state["pallets"].values():
            if pallet["status"] != "available":
                continue
            if pallet.get("sku") != line.get("sku"):
                continue
            if pallet.get("grade") != line.get("grade"):
                continue
            if pallet.get("site") != line.get("site"):
                continue
            candidates.append(pallet)
        candidates.sort(key=lambda p: p["id"])
        return candidates[:limit]

    def _line_committed_qty(self, order: str, line_id: str) -> int:
        statuses = {"reserved", "handed_off", "signed"}
        return sum(
            1
            for p in self.state["pallets"].values()
            if p.get("order") == order
            and p.get("line") == line_id
            and p.get("status") in statuses
            and p.get("transfer_state") != "pending_destination"
        )

    @staticmethod
    def _line_promised_qty(line: dict[str, Any]) -> int:
        # Absent an explicit smaller delivery commitment, the purchase qty is
        # the current commitment. Splittable lines may set promised_qty so the
        # warehouse only occupies the pallets actually promised now.
        promised = line.get("promised_qty")
        return int(line["qty"] if promised is None else promised)

    def _line_open_qty(self, order: str, line: dict[str, Any]) -> int:
        if line.get("status") != "active":
            return 0
        return max(
            0,
            self._line_promised_qty(line) - self._line_committed_qty(order, line["line"]),
        )

    def commit_quantity(
        self,
        order: str,
        line_id: str,
        qty: int,
        *,
        due_date: str | None = None,
        note: str | None = None,
    ) -> dict[str, Any]:
        with self.store.lock:
            order_state = self._get_order(order)
            line = order_state["lines"].get(str(line_id))
            if not line:
                raise NotFoundError("未找到采购行", details={"order": order, "line": line_id})
            if line.get("status") != "active":
                raise StateConflictError("采购行已失效，不能新增交货承诺", {"line": line_id})
            qty = int(qty)
            if qty < 0 or qty > int(line["qty"]):
                raise ValidationError(
                    "本次承诺量必须在 0 到采购行数量之间",
                    {"qty": qty, "line_qty": line["qty"]},
                )
            line["promised_qty"] = qty
            if due_date:
                line["due_date"] = due_date
            line["commitment_note"] = note
            line["committed_at"] = self.now()
            self._event("delivery_committed", order=order, line=line_id, qty=qty)
            result = self.line_view(order, line_id)
            self.save()
            return result

    def allocate(
        self,
        order: str,
        line_id: str,
        pallet_ids: Iterable[str] | None = None,
        qty: int | None = None,
    ) -> dict[str, Any]:
        with self.store.lock:
            order_state = self._get_order(order)
            line = order_state["lines"].get(str(line_id))
            if not line:
                raise NotFoundError("未找到采购行", details={"order": order, "line": line_id})
            if line.get("status") != "active":
                raise StateConflictError(
                    "采购行已作废/被替代，不能继续占用旧行库存；请按新版采购行备货",
                    details={"line": line_id, "status": line.get("status")},
                )
            committed = self._line_committed_qty(order, line_id)
            open_qty = self._line_open_qty(order, line)
            explicit_ids = list(pallet_ids) if pallet_ids is not None else None
            if qty is None:
                qty = open_qty if explicit_ids is None else len(explicit_ids)
            if qty < 0:
                raise ValidationError("备货数量不能为负")
            if qty > open_qty:
                raise StateConflictError(
                    "可再备货量不足",
                    details={"line": line_id, "open_qty": open_qty, "requested": qty},
                )

            chosen: list[dict[str, Any]] = []
            if explicit_ids is not None:
                ids = explicit_ids
                if len(ids) != qty:
                    raise ValidationError(
                        "显式托盘清单数量与 qty 不一致",
                        details={"pallet_count": len(ids), "qty": qty},
                    )
                if len(ids) > open_qty:
                    raise StateConflictError(
                        "指定托盘数量超过可再备货量",
                        details={"open_qty": open_qty, "pallet_ids": ids},
                    )
                for pallet_id in ids:
                    pallet = self.state["pallets"].get(pallet_id)
                    if not pallet:
                        raise NotFoundError("未找到托盘", details={"pallet": pallet_id})
                    if pallet["status"] != "available":
                        raise StateConflictError(
                            "托盘不是实际可用状态",
                            details={"pallet": pallet_id, "status": pallet["status"]},
                        )
                    for attr in ("sku", "grade", "site"):
                        if pallet.get(attr) != line.get(attr):
                            raise ValidationError(
                                f"托盘 {attr} 与采购行约定不一致",
                                details={
                                    "pallet": pallet_id,
                                    f"pallet_{attr}": pallet.get(attr),
                                    f"line_{attr}": line.get(attr),
                                },
                            )
                    chosen.append(pallet)
            else:
                chosen = self._matching_pallets(order, line, qty)
                if len(chosen) < qty:
                    raise StateConflictError(
                        "符合料号/质量/到货点约定的可用托盘不足",
                        details={
                            "line": line_id,
                            "requested": qty,
                            "available_matches": len(chosen),
                        },
                    )

            allocation_ids = []
            for pallet in chosen:
                alloc_id = f"ALLOC-{len(self.state['allocations']) + 1:05d}"
                allocation = {
                    "id": alloc_id,
                    "order": order,
                    "line": line_id,
                    "pallet": pallet["id"],
                    "qty": 1,
                    "status": "reserved",
                    "created_at": self.now(),
                    "released_at": None,
                }
                self.state["allocations"][alloc_id] = allocation
                allocation_ids.append(alloc_id)
                pallet.update(
                    {
                        "status": "reserved",
                        "order": order,
                        "line": line_id,
                        "origin_line": line_id,
                        "billing_line": line_id,
                    }
                )
                self._event(
                    "pallet_reserved",
                    order=order,
                    line=line_id,
                    pallet=pallet["id"],
                    allocation=alloc_id,
                )
            self.save()
            return {
                "order": order,
                "line": line_id,
                "allocation_ids": allocation_ids,
                "pallets": [p["id"] for p in chosen],
                "open_qty_after": max(0, open_qty - len(chosen)),
            }

    def auto_allocate(self, order: str) -> dict[str, Any]:
        """Reserve currently unmet active lines using exact sku/grade/site."""
        with self.store.lock:
            order_state = self._get_order(order)
            results = []
            # Earlier due dates first; stable line id as tie breaker.
            lines = sorted(
                order_state["lines"].values(),
                key=lambda line: (
                    line.get("due_date") or "9999-12-31",
                    str(line.get("line")),
                ),
            )
            for line in lines:
                if line.get("status") != "active":
                    continue
                open_qty = self._line_open_qty(order, line)
                if open_qty == 0:
                    continue
                matches = self._matching_pallets(order, line, open_qty)
                if not matches:
                    results.append(
                        {"line": line["line"], "allocated": [], "missing_qty": open_qty}
                    )
                    continue
                # Use the public method while lock is re-entrant.
                result = self.allocate(order, line["line"], [p["id"] for p in matches])
                results.append(
                    {
                        "line": line["line"],
                        "allocated": result["pallets"],
                        "missing_qty": open_qty - len(matches),
                    }
                )
            self.save()
            return {"order": order, "results": results}

    def release_pallet(self, pallet_id: str, reason: str = "manual_release") -> dict[str, Any]:
        with self.store.lock:
            pallet = self.state["pallets"].get(pallet_id)
            if not pallet:
                raise NotFoundError("未找到托盘", details={"pallet": pallet_id})
            if pallet["status"] in {"handed_off", "signed"}:
                raise StateConflictError(
                    "托盘已移交或已签收，不能作为未移交库存释放；需走客户撤销/改派确认",
                    details={"pallet": pallet_id, "status": pallet["status"]},
                )
            if pallet["status"] == "available":
                return {"pallet": pallet_id, "status": "available", "changed": False}
            self._release_one_pallet(pallet, reason)
            self.save()
            return {"pallet": pallet_id, "status": "available", "changed": True}

    def _release_one_pallet(self, pallet: dict[str, Any], reason: str) -> None:
        old_line = pallet.get("line")
        for alloc in reversed(list(self.state["allocations"].values())):
            if (
                alloc.get("pallet") == pallet["id"]
                and alloc.get("status") == "reserved"
            ):
                alloc["status"] = "released"
                alloc["released_at"] = self.now()
                alloc["release_reason"] = reason
                break
        self._event(
            "pallet_released",
            pallet=pallet["id"],
            order=pallet.get("order"),
            line=old_line,
            reason=reason,
        )
        pallet.update(
            {
                "status": "available",
                "order": None,
                "line": None,
                "origin_line": None,
                "billing_line": None,
                "cancel_state": None,
                "transfer_state": None,
            }
        )

    def _release_line_reservations(self, order: str, line_id: str, reason: str) -> None:
        for pallet in list(self.state["pallets"].values()):
            if (
                pallet.get("order") == order
                and pallet.get("line") == line_id
                and pallet.get("status") == "reserved"
            ):
                self._release_one_pallet(pallet, reason)

    # --------------------------------------------------------------- handoff
    def record_handoff(
        self,
        pallets: list[str],
        *,
        ref: str | None = None,
        vehicle: str | None = None,
        place: str | None = None,
        when: str | None = None,
        **extra: Any,
    ) -> dict[str, Any]:
        with self.store.lock:
            if not pallets:
                raise ValidationError("承运人移交至少需要一个托盘")
            pallet_ids = list(pallets)
            if len(set(pallet_ids)) != len(pallet_ids):
                raise ValidationError("移交清单中托盘身份重复")
            handoff_ref = ref or f"HANDOFF-{len(self.state['handoffs']) + 1:05d}"
            existing = self.state["handoffs"].get(handoff_ref)
            if existing:
                if existing.get("pallets") != pallet_ids:
                    raise ConflictError("同一移交号对应不同托盘清单")
                return existing

            pallet_records = []
            order_ids: set[str] = set()
            for pallet_id in pallet_ids:
                pallet = self.state["pallets"].get(pallet_id)
                if not pallet:
                    raise NotFoundError("未找到托盘", details={"pallet": pallet_id})
                if pallet["status"] != "reserved":
                    raise StateConflictError(
                        "只有已备货占用的托盘可以移交承运人",
                        details={"pallet": pallet_id, "status": pallet["status"]},
                    )
                pallet_records.append(pallet)
                if pallet.get("order"):
                    order_ids.add(pallet["order"])

            for order in order_ids:
                self._validate_group_handoff(order, pallet_ids)

            at = when or self.now()
            handoff = {
                "ref": handoff_ref,
                "vehicle": vehicle,
                "place": place,
                "when": at,
                "pallets": pallet_ids,
                "extra": extra,
                "recorded_at": self.now(),
            }
            self.state["handoffs"][handoff_ref] = handoff
            for pallet in pallet_records:
                fact = {
                    "handoff_ref": handoff_ref,
                    "vehicle": vehicle,
                    "place": place,
                    "when": at,
                }
                pallet.update(
                    {
                        "status": "handed_off",
                        "handoff_ref": handoff_ref,
                        "handoff_vehicle": vehicle,
                        "handoff_at": at,
                        "handoff_place": place,
                        "transport_fact": fact,
                    }
                )
                for alloc in reversed(list(self.state["allocations"].values())):
                    if alloc.get("pallet") == pallet["id"] and alloc.get("status") == "reserved":
                        alloc["status"] = "handed"
                        alloc["handoff_ref"] = handoff_ref
                        alloc["handed_at"] = self.now()
                        break
                self._event("pallet_handoff_recorded", pallet=pallet["id"], **fact)
            self.save()
            return handoff

    def _validate_group_handoff(self, order: str, handoff_pallets: list[str]) -> None:
        order_state = self._get_order(order)
        handoff_set = set(handoff_pallets)
        groups: dict[str, list[dict[str, Any]]] = {}
        for line in order_state["lines"].values():
            group = line.get("group")
            if group and line.get("status") == "active":
                groups.setdefault(group, []).append(line)

        for group_name, lines in groups.items():
            line_ids = {line["line"] for line in lines}
            required = sum(int(line["qty"]) for line in lines)
            group_pallets = [
                p
                for p in self.state["pallets"].values()
                if p.get("order") == order and p.get("line") in line_ids
            ]
            reserved = [p for p in group_pallets if p["status"] == "reserved"]
            handed = [p for p in group_pallets if p["status"] in {"handed_off", "signed"}]
            included_reserved = [p for p in reserved if p["id"] in handoff_set]
            missing_from_handoff = [p["id"] for p in reserved if p["id"] not in handoff_set]
            total_complete = len(reserved) + len(handed)
            if missing_from_handoff:
                raise StateConflictError(
                    "成组约定必须整组一次交给车队，组内仍有已备货托盘未列入本次移交",
                    details={
                        "group": group_name,
                        "missing_pallets": missing_from_handoff,
                    },
                )
            if total_complete < required:
                raise StateConflictError(
                    "成组约定尚未完整备货，不能交给车队",
                    details={
                        "group": group_name,
                        "required_qty": required,
                        "committed_qty": total_complete,
                    },
                )
            # Every included pallet must belong to this order's group; caller's
            # pallets already have lines. Cross-group pallets are independently
            # checked by their own group.
            _ = included_reserved

    # -------------------------------------------------------- notices/exchange
    def queue_exchange(
        self,
        exchange_ref: str,
        request: dict[str, Any],
        *,
        kind: str | None = None,
        business_ref: str | None = None,
    ) -> dict[str, Any]:
        with self.store.lock:
            if not isinstance(request, dict):
                raise ValidationError("交换请求必须是 JSON 对象")
            request_hash = canonical_hash(request)
            op = self.state["exchanges"].get(exchange_ref)
            if op:
                if op["request_hash"] != request_hash:
                    conflict = self._conflict(
                        f"exchange-request:{exchange_ref}",
                        "同一交换引用出现不同请求内容",
                        {"exchange_ref": exchange_ref},
                    )
                    self.save()
                    raise ConflictError(
                        "交换引用已用于不同请求",
                        details={"exchange_ref": exchange_ref, "conflict": conflict},
                    )
                return op

            inferred_kind = kind
            if inferred_kind is None:
                if request.get("cancel") is not None:
                    inferred_kind = "cancellation"
                elif request.get("ASN_ref") or request.get("notice_ref"):
                    inferred_kind = "asn"
                else:
                    inferred_kind = "generic"
            biz_ref = (
                business_ref
                or request.get("ASN_ref")
                or request.get("notice_ref")
                or exchange_ref
            )
            op = {
                "exchange_ref": exchange_ref,
                "kind": inferred_kind,
                "business_ref": biz_ref,
                "request": copy.deepcopy(request),
                "request_hash": request_hash,
                "status": "queued",
                "peer_record_possible": False,
                "attempts": 0,
                "receipt": None,
                "receipt_observations": [],
                "last_error": None,
                "last_http_status": None,
                "created_at": self.now(),
                "updated_at": self.now(),
                "receipted_at": None,
            }
            self.state["exchanges"][exchange_ref] = op
            self._event(
                "exchange_queued",
                exchange_ref=exchange_ref,
                kind=inferred_kind,
                business_ref=biz_ref,
            )

            if inferred_kind == "asn":
                self._register_notice_from_request(op)
            elif inferred_kind == "cancellation":
                self._mark_cancellation_request(op)
            self.save()
            return op

    def _register_notice_from_request(self, op: dict[str, Any]) -> dict[str, Any]:
        request = op["request"]
        notice_ref = str(op["business_ref"])
        pallet_ids = [str(x) for x in request.get("pallets", [])]
        existing = self.state["notices"].get(notice_ref)
        if existing:
            return existing
        line_snapshot: dict[str, str] = {}
        transport_snapshot: dict[str, Any] = {}
        order = None
        for pallet_id in pallet_ids:
            pallet = self.state["pallets"].get(pallet_id)
            if not pallet:
                raise NotFoundError("预告包含未登记托盘", details={"pallet": pallet_id})
            line_snapshot[pallet_id] = pallet.get("line") or pallet.get("origin_line")
            transport_snapshot[pallet_id] = pallet.get("transport_fact")
            order = order or pallet.get("order")
            # This notice becomes the only current notice for the pallet unless
            # a prior notice was explicitly cancelled by the customer.
            pallet["notice_ref"] = notice_ref
            pallet["active_notice_ref"] = notice_ref
        notice = {
            "notice_ref": notice_ref,
            "exchange_ref": op["exchange_ref"],
            "protocol": "old" if "ASN_ref" in request else "new",
            "site": request.get("site"),
            "pallets": pallet_ids,
            "order": order,
            "line_snapshot": line_snapshot,
            "transport_snapshot": transport_snapshot,
            "status": "queued",
            "accept_id": None,
            "receipt": None,
            "created_at": self.now(),
            "accepted_at": None,
        }
        self.state["notices"][notice_ref] = notice
        return notice

    def _mark_cancellation_request(self, op: dict[str, Any]) -> None:
        request = op["request"]
        notice_ref = str(request.get("notice_ref") or op["business_ref"])
        notice = self.state["notices"].get(notice_ref)
        pallet_ids = [str(x) for x in request.get("cancel", [])]
        if notice is None:
            # The notice may have been created externally before this service
            # database existed. Preserve the request and reconcile receipts.
            notice = {
                "notice_ref": notice_ref,
                "exchange_ref": None,
                "pallets": pallet_ids,
                "status": "unknown_external",
                "line_snapshot": {},
                "transport_snapshot": {},
            }
            self.state["notices"][notice_ref] = notice
        for pallet_id in pallet_ids:
            pallet = self.state["pallets"].get(pallet_id)
            if pallet:
                pallet["cancel_state"] = "requested"
                pallet["cancellation_exchange_ref"] = op["exchange_ref"]
        notice.setdefault("cancellation_refs", []).append(op["exchange_ref"])

    def create_notice(
        self,
        notice_ref: str,
        pallet_ids: list[str],
        *,
        site: str | None = None,
        protocol: str = "old",
        exchange_ref: str | None = None,
        replacement: bool = False,
    ) -> dict[str, Any]:
        with self.store.lock:
            if notice_ref in self.state["notices"]:
                raise ConflictError("预告引用已存在，不能删除重发；请使用撤销/回执流程")
            if not pallet_ids:
                raise ValidationError("到货预告至少包含一个托盘")
            resolved_site = site
            previous_refs: dict[str, str | None] = {}
            for pallet_id in pallet_ids:
                pallet = self.state["pallets"].get(pallet_id)
                if not pallet:
                    raise NotFoundError("未找到托盘", details={"pallet": pallet_id})
                if pallet["status"] not in {"handed_off", "signed"}:
                    raise StateConflictError(
                        "托盘尚未移交承运人，不能发送已发运到货预告",
                        details={"pallet": pallet_id, "status": pallet["status"]},
                    )
                current_ref = pallet.get("active_notice_ref") or pallet.get("notice_ref")
                previous_refs[pallet_id] = current_ref
                if current_ref:
                    current_notice = self.state["notices"].get(current_ref)
                    unresolved = (
                        current_notice is None
                        or current_notice.get("status") in {"queued", "unknown"}
                        or pallet.get("cancel_state") not in {"accepted", None}
                    )
                    # If cancel_state is refused, the old notice remains the
                    # sole effective notice. If requested, wait for customer.
                    if unresolved and not (
                        replacement and pallet.get("cancel_state") == "accepted"
                    ):
                        raise StateConflictError(
                            "托盘已有尚未查清/未确认撤销的预告，不能重新预告",
                            details={
                                "pallet": pallet_id,
                                "notice_ref": current_ref,
                                "notice_status": (current_notice or {}).get("status"),
                                "cancel_state": pallet.get("cancel_state"),
                            },
                        )
                if replacement and pallet.get("transfer_state") != "transferred":
                    raise StateConflictError(
                        "只有客户确认撤销并已按认可承接关系改派的托盘，才能生成替代预告",
                        details={"pallet": pallet_id, "transfer_state": pallet.get("transfer_state")},
                    )
                resolved_site = resolved_site or pallet.get("handoff_place") or pallet.get("site")

            key_name = "ASN_ref" if protocol == "old" else "notice_ref"
            request: dict[str, Any] = {
                key_name: notice_ref,
                "site": resolved_site,
                "pallets": list(pallet_ids),
            }
            ex_ref = exchange_ref or notice_ref
            op = self.queue_exchange(ex_ref, request, kind="asn", business_ref=notice_ref)
            notice = self.state["notices"][notice_ref]
            notice["replacement"] = replacement
            if replacement:
                notice["replaces"] = [previous_refs[p] for p in pallet_ids]
                for pallet_id in pallet_ids:
                    pallet = self.state["pallets"][pallet_id]
                    # Preserve original notice for late receipts/audit, but
                    # mark the new replacement as active for receiving.
                    pallet["original_notice_ref"] = previous_refs[pallet_id]
                    pallet["active_notice_ref"] = notice_ref
                    pallet["notice_ref"] = notice_ref
            self.save()
            return op

    def request_cancellation(
        self,
        notice_ref: str,
        pallet_ids: list[str],
        *,
        exchange_ref: str | None = None,
        request: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self.store.lock:
            ref = exchange_ref or f"cancel-{notice_ref}"
            body = request or {"notice_ref": notice_ref, "cancel": list(pallet_ids)}
            op = self.queue_exchange(ref, body, kind="cancellation", business_ref=notice_ref)
            self.reconcile_transfer_cases(
                self.state["notices"].get(notice_ref, {}).get("order")
            )
            self.save()
            return op

    def mark_exchange_unknown(
        self, exchange_ref: str, error: str, *, http_status: int | None = None
    ) -> dict[str, Any]:
        with self.store.lock:
            op = self.state["exchanges"].get(exchange_ref)
            if not op:
                raise NotFoundError("未找到交换操作", details={"exchange_ref": exchange_ref})
            op["status"] = "unknown"
            op["peer_record_possible"] = True
            op["last_error"] = error
            op["last_http_status"] = http_status
            op["updated_at"] = self.now()
            if op.get("kind") == "asn":
                notice = self.state["notices"].get(str(op.get("business_ref")))
                if notice and notice.get("status") != "accepted":
                    notice["status"] = "unknown"
            self.save()
            return op

    def apply_receipt(
        self,
        exchange_ref: str,
        receipt: dict[str, Any],
        *,
        source: str = "poll",
    ) -> dict[str, Any]:
        with self.store.lock:
            op = self.state["exchanges"].get(exchange_ref)
            if op is None:
                # Keep otherwise unroutable customer receipts queryable.
                self.state.setdefault("unmatched_receipts", {})[exchange_ref] = receipt
                raise NotFoundError(
                    "收到回执但找不到对应交换请求，已留存待查",
                    details={"exchange_ref": exchange_ref},
                )

            observation = {"at": self.now(), "source": source, "receipt": copy.deepcopy(receipt)}
            op.setdefault("receipt_observations", []).append(observation)
            op["receipt"] = copy.deepcopy(receipt)
            op["status"] = "receipted"
            op["receipted_at"] = self.now()
            op["updated_at"] = self.now()
            op["last_error"] = None

            notice_ref = str(
                receipt.get("notice_ref")
                or op.get("business_ref")
                or (op.get("request") or {}).get("ASN_ref")
                or ""
            )
            notice = self.state["notices"].get(notice_ref)
            if notice is not None and receipt.get("state") == "accepted":
                notice["status"] = "accepted"
                notice["accept_id"] = receipt.get("accept_id")
                notice["receipt"] = copy.deepcopy(receipt)
                notice["accepted_at"] = notice.get("accepted_at") or self.now()

            site_default = receipt.get("site") or (notice or {}).get("site")

            for pallet_id in receipt.get("accepted_cancel", []) or []:
                self._apply_cancel_outcome(pallet_id, "accepted", exchange_ref, notice_ref)
            for pallet_id in receipt.get("refused_cancel", []) or []:
                self._apply_cancel_outcome(pallet_id, "refused", exchange_ref, notice_ref)

            signature_issues = []
            for signed in receipt.get("signed", []) or []:
                if isinstance(signed, dict):
                    try:
                        self.register_signature(
                            str(signed.get("signature") or signed.get("sign_no") or ""),
                            str(signed.get("pallet")),
                            signed.get("at") or self.now(),
                            site=signed.get("site") or site_default,
                            source_exchange=exchange_ref,
                            notice_ref=notice_ref or None,
                            raw=signed,
                        )
                    except DeliveryError as exc:
                        # Conflicting sign facts are already recorded as open
                        # conflicts. Other facts in the same receipt continue.
                        signature_issues.append(
                            {"signed": signed, "code": exc.code, "message": exc.message}
                        )
            if signature_issues:
                op["signature_issues"] = signature_issues

            # Optional explicit customer reassignments. Supported shapes:
            # {"reassign": [{"pallet":"T02","to":"21"}]} or
            # {"agreed_reassign": ["T02"]} with a destination mapping.
            reassignments = receipt.get("reassign") or receipt.get("reassigned") or []
            if isinstance(reassignments, dict):
                reassignments = [
                    {"pallet": pallet_id, "to": to_line}
                    for pallet_id, to_line in reassignments.items()
                ]
            for item in reassignments:
                if isinstance(item, str):
                    continue
                try:
                    self.confirm_reassignment(
                        item.get("pallet"),
                        item.get("to") or item.get("to_line"),
                        exchange_ref=exchange_ref,
                        customer_confirmed=True,
                        receipt=receipt,
                    )
                except StateConflictError as exc:
                    # A signed pallet in the same/late receipt is retained on
                    # its original line; record why the mapping was not applied.
                    self._conflict(
                        f"reassign-signed:{exchange_ref}:{item.get('pallet')}",
                        "客户回执要求改派已签收托盘；签收事实优先，需对方核对",
                        {"item": item, "reason": exc.message},
                    )

            order = (notice or {}).get("order")
            if not order:
                for pallet_id in (
                    list(receipt.get("accepted_cancel", []) or [])
                    + list(receipt.get("refused_cancel", []) or [])
                ):
                    pallet = self.state["pallets"].get(str(pallet_id))
                    if pallet and pallet.get("order"):
                        order = pallet["order"]
                        break
            if order:
                self.reconcile_transfer_cases(order)
            self.save()
            return op

    def _apply_cancel_outcome(
        self, pallet_id: str, outcome: str, exchange_ref: str, notice_ref: str
    ) -> None:
        pallet = self.state["pallets"].get(str(pallet_id))
        if not pallet:
            self._conflict(
                f"receipt-pallet:{exchange_ref}:{pallet_id}",
                "回执包含未登记托盘，需对方核对",
                {"exchange_ref": exchange_ref, "pallet": pallet_id},
            )
            return
        if notice_ref and pallet.get("notice_ref") and pallet["notice_ref"] != notice_ref:
            # A replacement notice can make active_notice_ref differ. Cancellation
            # receipts identify the old notice_ref explicitly, so compare against
            # original_notice_ref/notice history rather than rejecting.
            if pallet.get("original_notice_ref") != notice_ref:
                self._conflict(
                    f"receipt-notice:{exchange_ref}:{pallet_id}",
                    "回执托盘与预告引用不匹配，需对方核对",
                    {"pallet": pallet_id, "receipt_notice": notice_ref},
                )
                return
        pallet["cancel_state"] = outcome
        pallet.setdefault("cancellation_by_notice", {})[notice_ref] = outcome
        pallet["cancel_receipt_exchange_ref"] = exchange_ref
        pallet["cancel_resolved_at"] = self.now()
        if outcome == "refused":
            pallet["transfer_state"] = "kept_original"
            pallet["billing_line"] = pallet.get("origin_line") or pallet.get("line")
        elif outcome == "accepted" and pallet.get("transfer_state") != "transferred":
            pallet["transfer_state"] = "cancel_accepted_pending_destination"
        self._event(
            "cancellation_outcome",
            pallet=pallet_id,
            outcome=outcome,
            exchange_ref=exchange_ref,
            notice_ref=notice_ref,
        )

    # ---------------------------------------------------------- signatures
    def register_signature(
        self,
        signature: str,
        pallet_id: str,
        at: str,
        *,
        site: str | None = None,
        source_exchange: str | None = None,
        notice_ref: str | None = None,
        raw: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self.store.lock:
            if not signature:
                raise ValidationError("签收记录缺少签号")
            pallet = self.state["pallets"].get(str(pallet_id))
            if not pallet:
                self._conflict(
                    f"signature-pallet:{signature}",
                    "签收回执包含未登记托盘",
                    {"signature": signature, "pallet": pallet_id},
                )
                raise NotFoundError("未找到签收托盘", details={"pallet": pallet_id})

            sign_site = site or pallet.get("sign_site") or pallet.get("handoff_place") or pallet.get("site")
            if not sign_site:
                raise ValidationError("签收必须能够确定外部站点")

            for known_key in self.state["signature_index"].get(signature, []):
                known = self.state["signatures"][known_key]
                if known["site"] != sign_site:
                    conflict = self._conflict(
                        f"signature-site:{signature}",
                        "相同签号确认了不同站点，事实需对方核对",
                        {
                            "signature": signature,
                            "known_site": known["site"],
                            "received_site": sign_site,
                            "known_pallet": known.get("pallet"),
                            "received_pallet": pallet_id,
                        },
                    )
                    self.save()
                    raise ConflictError(
                        "签号站点冲突，已挂起待对方核对",
                        details={"signature": signature, "conflict": conflict},
                    )
                if known["pallet"] != pallet_id:
                    conflict = self._conflict(
                        f"signature-pallet-conflict:{signature}:{sign_site}",
                        "相同签号/站点对应不同托盘，需对方核对",
                        {"known": known, "received_pallet": pallet_id},
                    )
                    self.save()
                    raise ConflictError("签号与已确认托盘冲突", details={"conflict": conflict})
                # Exact redelivery: never count twice.
                known.setdefault("redeliveries", []).append(
                    {"at": self.now(), "source_exchange": source_exchange, "raw": raw}
                )
                return {"duplicate": True, "settlement": known}

            effective_notice_ref = (
                notice_ref
                or pallet.get("original_notice_ref")
                or pallet.get("notice_ref")
                or pallet.get("active_notice_ref")
            )
            origin_line = pallet.get("origin_line") or pallet.get("line")
            # Once physically signed under the then-effective notice, an
            # unsigned remainder may still be reassigned, but this pallet does
            # not move later.
            billing_line = pallet.get("billing_line") or pallet.get("line") or origin_line
            settlement = {
                "id": f"SETTLE-{len(self.state['settlements']) + 1:05d}",
                "signature_key": f"{signature}|{sign_site}",
                "signature": signature,
                "site": sign_site,
                "pallet": pallet_id,
                "order": pallet.get("order"),
                "line": billing_line,
                "origin_line": origin_line,
                "notice_ref": effective_notice_ref,
                "original_notice_ref": pallet.get("original_notice_ref") or effective_notice_ref,
                "handoff_ref": pallet.get("handoff_ref"),
                "transport_fact": pallet.get("transport_fact"),
                "signed_at": at,
                "recorded_at": self.now(),
                "source_exchange": source_exchange,
                "counted_qty": 1,
            }
            key = f"{signature}|{sign_site}"
            record = dict(settlement)
            record["redeliveries"] = []
            self.state["signatures"][key] = record
            self.state["signature_index"].setdefault(signature, []).append(key)
            self.state["settlements"].append(settlement)

            pallet.update(
                {
                    "status": "signed",
                    "signature": signature,
                    "sign_site": sign_site,
                    "signed_at": at,
                    "billing_line": billing_line,
                }
            )
            self._event(
                "pallet_signed",
                pallet=pallet_id,
                signature=signature,
                site=sign_site,
                line=billing_line,
                notice_ref=effective_notice_ref,
            )
            if pallet.get("order"):
                self.reconcile_transfer_cases(pallet["order"])
            self.save()
            return {"duplicate": False, "settlement": settlement}

    # ------------------------------------------------------- line succession
    def confirm_reassignment(
        self,
        pallet_id: str,
        to_line: str,
        *,
        exchange_ref: str | None = None,
        customer_confirmed: bool = True,
        receipt: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self.store.lock:
            pallet = self.state["pallets"].get(str(pallet_id or ""))
            if not pallet:
                raise NotFoundError("未找到托盘", details={"pallet": pallet_id})
            if not customer_confirmed:
                raise ValidationError("改派必须有客户确认")
            if pallet.get("status") == "signed":
                raise StateConflictError(
                    "托盘已经凭原预告实际签收；已签收量留在原行核账，不能再改派",
                    {
                        "pallet": pallet_id,
                        "signature": pallet.get("signature"),
                        "billing_line": pallet.get("billing_line"),
                    },
                )
            if pallet.get("cancel_state") not in {"accepted"} and not (
                receipt and receipt.get("agreed_reassign")
            ):
                # An explicit receipt mapping is itself the customer agreement;
                # otherwise require an accepted cancellation first.
                raise StateConflictError(
                    "客户尚未确认撤销/改派，不能移动原预告下的托盘",
                    details={"pallet": pallet_id, "cancel_state": pallet.get("cancel_state")},
                )
            order = pallet.get("order")
            if not order:
                raise ValidationError("托盘尚未关联订单")
            order_state = self._get_order(order)
            from_line = pallet.get("origin_line") or pallet.get("line")
            target = order_state["lines"].get(str(to_line))
            if not target:
                raise NotFoundError("未找到改派目标采购行", details={"to_line": to_line})

            existing_edge_id = pallet.get("transfer_edge_id")
            if existing_edge_id and pallet.get("line") == str(to_line):
                return {"duplicate": True, "pallet": pallet_id, "to_line": to_line}

            candidates = [
                edge
                for edge in order_state["successions"]
                if edge["from_line"] == str(from_line) and edge["to_line"] == str(to_line)
            ]
            chosen = None
            for edge in candidates:
                used = self._edge_transferred_count(edge["edge_id"])
                if used < int(edge["amount"]):
                    chosen = edge
                    break
            if chosen is None:
                raise StateConflictError(
                    "客户确认的承接关系不存在或已超过 succession 约定的最大量",
                    {"from_line": from_line, "to_line": to_line},
                )
            transfer = self._perform_transfer(
                pallet,
                chosen,
                target,
                basis="customer_explicit_reassignment",
                exchange_ref=exchange_ref,
            )
            self.reconcile_transfer_cases(order)
            self.save()
            return transfer

    def _edge_transferred_count(self, edge_id: str) -> int:
        return sum(
            1
            for transfer in self.state["transfers"]
            if transfer.get("edge_id") == edge_id and transfer.get("status") == "active"
        )

    def _perform_transfer(
        self,
        pallet: dict[str, Any],
        edge: dict[str, Any],
        target_line: dict[str, Any],
        *,
        basis: str,
        exchange_ref: str | None = None,
    ) -> dict[str, Any]:
        edge_id = edge["edge_id"]
        if pallet.get("transfer_edge_id") == edge_id and pallet.get("line") == edge["to_line"]:
            return next(
                t
                for t in self.state["transfers"]
                if t.get("pallet") == pallet["id"] and t.get("edge_id") == edge_id
            )
        used = self._edge_transferred_count(edge_id)
        already = any(
            t.get("pallet") == pallet["id"] and t.get("edge_id") == edge_id
            for t in self.state["transfers"]
        )
        if not already and used >= int(edge["amount"]):
            raise StateConflictError(
                "succession 承接量已达上限",
                {"edge_id": edge_id, "amount": edge["amount"]},
            )

        transfer = {
            "id": f"TR-{len(self.state['transfers']) + 1:05d}",
            "status": "active",
            "order": edge["order"],
            "pallet": pallet["id"],
            "qty": 1,
            "from_line": edge["from_line"],
            "to_line": edge["to_line"],
            "edge_id": edge_id,
            "basis": basis,
            "exchange_ref": exchange_ref,
            "notice_ref": pallet.get("notice_ref"),
            "original_notice_ref": pallet.get("original_notice_ref") or pallet.get("notice_ref"),
            "handoff_ref": pallet.get("handoff_ref"),
            "transport_fact": pallet.get("transport_fact"),
            "at": self.now(),
        }
        self.state["transfers"].append(transfer)
        pallet.update(
            {
                "line": edge["to_line"],
                "billing_line": edge["to_line"],
                "transfer_state": "transferred",
                "transfer_edge_id": edge_id,
                "transfer_basis": basis,
            }
        )
        self._event(
            "pallet_transferred_line",
            pallet=pallet["id"],
            from_line=edge["from_line"],
            to_line=edge["to_line"],
            basis=basis,
        )
        return transfer

    def reconcile_transfer_cases(self, order: str | None = None) -> list[dict[str, Any]]:
        """Create/update waiting states for handed pallets on changed lines."""
        if order is None:
            orders = list(self.state["orders"].keys())
        else:
            orders = [order]
        touched: list[dict[str, Any]] = []
        for order_id in orders:
            order_state = self.state["orders"].get(order_id)
            if not order_state:
                continue
            outgoing: dict[str, list[dict[str, Any]]] = {}
            for edge in order_state.get("successions", []):
                outgoing.setdefault(edge["from_line"], []).append(edge)

            for pallet in self.state["pallets"].values():
                if pallet.get("order") != order_id:
                    continue
                if pallet.get("status") not in {"handed_off", "signed"}:
                    continue
                origin = pallet.get("origin_line") or pallet.get("line")
                line_def = order_state["lines"].get(origin or "")
                changed = bool(
                    origin
                    and (
                        outgoing.get(origin)
                        or (line_def and line_def.get("status") != "active")
                    )
                )
                case_key = f"{order_id}:{pallet['id']}"
                case = self.state["transfer_cases"].get(case_key)
                if not changed:
                    if case and case.get("state") == "not_required":
                        continue
                    if case is None:
                        continue
                if case is None:
                    case = {
                        "key": case_key,
                        "order": order_id,
                        "pallet": pallet["id"],
                        "from_line": origin,
                        "state": "open",
                        "waiting_on": None,
                        "next_action": None,
                        "reasons": [],
                        "to_line": None,
                        "notice_ref": pallet.get("notice_ref"),
                        "exchange_ref": None,
                        "updated_at": self.now(),
                    }
                    self.state["transfer_cases"][case_key] = case

                case["updated_at"] = self.now()
                case["from_line"] = origin
                case["notice_ref"] = pallet.get("original_notice_ref") or pallet.get("notice_ref")
                case["to_line"] = pallet.get("line") if pallet.get("transfer_state") == "transferred" else None
                reasons: list[str] = []

                if pallet.get("transfer_state") == "transferred":
                    case["state"] = "transferred_with_transport_fact"
                    case["waiting_on"] = None
                    case["next_action"] = None
                    case["exchange_ref"] = pallet.get("cancel_receipt_exchange_ref")
                    case["reasons"] = ["客户已确认撤销/改派，且承接关系与余量校验通过"]
                    touched.append(case)
                    continue

                if pallet.get("status") == "signed":
                    case["state"] = "settled_on_original_line"
                    case["waiting_on"] = None
                    case["next_action"] = None
                    case["to_line"] = pallet.get("billing_line")
                    case["reasons"] = ["托盘已凭原预告签收；未获改派确认，留在原行核账"]
                    touched.append(case)
                    continue

                notice_ref = case["notice_ref"]
                notice = self.state["notices"].get(notice_ref or "")
                exchange_ref = (notice or {}).get("exchange_ref") or pallet.get("notice_exchange_ref")
                if notice and notice.get("status") in {"queued", "unknown"}:
                    case["state"] = "awaiting_notice_receipt"
                    case["waiting_on"] = "customer_exchange"
                    case["exchange_ref"] = exchange_ref
                    case["next_action"] = (
                        f"GET /receipts/{exchange_ref}" if exchange_ref else "查询原预告回执"
                    )
                    reasons.append("原预告发送结果未查清，超时或 503 也可能已被客户受理")
                    case["reasons"] = reasons
                    touched.append(case)
                    continue

                cancel_state = pallet.get("cancel_state")
                cancel_ex_ref = pallet.get("cancellation_exchange_ref") or pallet.get(
                    "cancel_receipt_exchange_ref"
                )
                if cancel_state is None:
                    case["state"] = "awaiting_cancellation_request"
                    case["waiting_on"] = "procurement_or_warehouse"
                    case["exchange_ref"] = None
                    case["next_action"] = "对原预告提交按托盘撤销/改派询问"
                    reasons.append("succession 不代表客户同意撤回预告")
                elif cancel_state == "requested":
                    op = self.state["exchanges"].get(cancel_ex_ref or "")
                    if op and op.get("status") in {"queued", "unknown"}:
                        case["state"] = "awaiting_cancellation_receipt"
                        case["waiting_on"] = "exchange_worker_then_customer_exchange"
                        case["exchange_ref"] = cancel_ex_ref
                        case["next_action"] = f"同步交换引用 {cancel_ex_ref} 的回执"
                        reasons.append("撤销/改派请求已发出，但客户受理结果尚未查明")
                    else:
                        case["state"] = "awaiting_cancellation_receipt"
                        case["waiting_on"] = "customer_exchange"
                        case["exchange_ref"] = cancel_ex_ref
                        case["next_action"] = f"GET /receipts/{cancel_ex_ref}"
                        reasons.append("等待客户明确同意撤销/改派或拒绝撤销")
                elif cancel_state == "refused":
                    self._keep_original(pallet, "customer_refused_cancel")
                    case["state"] = "kept_original_customer_refused"
                    case["waiting_on"] = None
                    case["next_action"] = None
                    case["to_line"] = origin
                    reasons.append("客户明确拒绝撤销；原预告仍是唯一收货预告")
                elif cancel_state == "accepted":
                    destination = self._unique_transfer_destination(order_state, pallet)
                    if isinstance(destination, dict) and "edge" in destination:
                        edge, target = destination["edge"], destination["line"]
                        self._perform_transfer(
                            pallet,
                            edge,
                            target,
                            basis="accepted_cancel_unique_succession_match",
                            exchange_ref=pallet.get("cancel_receipt_exchange_ref"),
                        )
                        case["state"] = "transferred_with_transport_fact"
                        case["to_line"] = target["line"]
                        reasons.append("撤销已受理；唯一符合 succession 余量及 grade/site 的新行")
                    else:
                        case["state"] = "awaiting_reassignment_destination"
                        case["waiting_on"] = "customer_or_procurement_confirmation"
                        case["next_action"] = "请客户明确该托盘改派到哪一条认可的新采购行"
                        reasons.append(destination.get("reason", "承接目标不明确"))
                else:
                    case["state"] = "open"
                    case["waiting_on"] = "procurement"
                    case["next_action"] = "核对撤销/改派状态"

                case["reasons"] = reasons
                touched.append(case)
        return touched

    def _unique_transfer_destination(
        self, order_state: dict[str, Any], pallet: dict[str, Any]
    ) -> dict[str, Any] | dict[str, str] | None:
        origin = pallet.get("origin_line") or pallet.get("line")
        candidates = []
        for edge in order_state.get("successions", []):
            if edge["from_line"] != origin:
                continue
            if self._edge_transferred_count(edge["edge_id"]) >= int(edge["amount"]):
                continue
            target = order_state["lines"].get(edge["to_line"])
            if not target or target.get("status") != "active":
                continue
            # Quantity equality alone is deliberately not enough. Exact quality
            # and arrival-site agreement identifies the operational destination.
            if all(pallet.get(attr) == target.get(attr) for attr in ("sku", "grade", "site")):
                candidates.append({"edge": edge, "line": target})
        if len(candidates) == 1:
            return candidates[0]
        if not candidates:
            return {"reason": "没有仍有余量且 sku/grade/site 完全匹配的认可承接行"}
        return {"reason": "存在多个可承接新行，必须由客户逐托盘确认目标行"}

    def _keep_original(self, pallet: dict[str, Any], reason: str) -> None:
        origin = pallet.get("origin_line") or pallet.get("line")
        pallet["line"] = origin
        pallet["billing_line"] = origin
        if pallet.get("transfer_state") != "transferred":
            pallet["transfer_state"] = "kept_original"
        pallet["keep_reason"] = reason

    # ------------------------------------------------------------- queries
    def waits(self, order: str | None = None) -> list[dict[str, Any]]:
        with self.store.lock:
            self.reconcile_transfer_cases(order)
            waits: list[dict[str, Any]] = []
            for case in self.state["transfer_cases"].values():
                if order and case.get("order") != order:
                    continue
                if case.get("waiting_on"):
                    waits.append(dict(case))
            for rev in self.state["revisions"].values():
                if order and rev.get("order") != order:
                    continue
                if rev.get("status") in {"incomplete", "awaiting_base"}:
                    waits.append(
                        {
                            "kind": "revision_not_effective",
                            "order": rev["order"],
                            "revision": rev["revision"],
                            "state": rev["status"],
                            "missing_parts": rev.get("missing_parts"),
                            "waiting_for_revision": rev.get("waiting_for_revision"),
                            "waiting_on": "customer_or_partner_message",
                        }
                    )
            for op in self.state["exchanges"].values():
                if op.get("status") in {"queued", "unknown"}:
                    notice = self.state["notices"].get(str(op.get("business_ref")))
                    if order and (not notice or notice.get("order") != order):
                        continue
                    waits.append(
                        {
                            "kind": "exchange_receipt",
                            "exchange_ref": op["exchange_ref"],
                            "business_ref": op.get("business_ref"),
                            "state": op["status"],
                            "waiting_on": "exchange_worker/customer_exchange",
                            "next_action": f"POST /api/exchanges/{op['exchange_ref']}/sync",
                            "last_error": op.get("last_error"),
                        }
                    )
            for conflict in self.state["conflicts"]:
                if conflict.get("status") == "open":
                    waits.append(
                        {
                            "kind": "conflict",
                            "conflict_id": conflict["id"],
                            "waiting_on": "counterparty_confirmation",
                            "message": conflict["message"],
                            "details": conflict.get("details"),
                        }
                    )
            return waits

    def line_view(self, order: str, line_id: str) -> dict[str, Any]:
        with self.store.lock:
            order_state = self._get_order(order)
            line = order_state["lines"].get(str(line_id))
            if not line:
                raise NotFoundError("未找到采购行", details={"line": line_id})
            pallet_ids = [
                p["id"]
                for p in self.state["pallets"].values()
                if p.get("order") == order
                and (p.get("line") == line_id or p.get("origin_line") == line_id)
            ]
            buckets = {
                "available_to_allocate": 0,
                "reserved_ready": 0,
                "handed_in_transit": 0,
                "signed": 0,
                "cancel_pending": 0,
                "cancel_accepted_pending_destination": 0,
                "transferred_out": 0,
                "transferred_in": 0,
            }
            pallets = []
            for pid in pallet_ids:
                p = self.state["pallets"][pid]
                item = {
                    "pallet": pid,
                    "status": p["status"],
                    "current_line": p.get("line"),
                    "origin_line": p.get("origin_line"),
                    "billing_line": p.get("billing_line"),
                    "cancel_state": p.get("cancel_state"),
                    "transfer_state": p.get("transfer_state"),
                    "notice_ref": p.get("notice_ref"),
                    "handoff_ref": p.get("handoff_ref"),
                    "signature": p.get("signature"),
                }
                pallets.append(item)
                if p.get("origin_line") == line_id and p.get("line") != line_id:
                    buckets["transferred_out"] += 1
                    continue
                if p.get("line") == line_id and p.get("origin_line") not in (None, line_id):
                    buckets["transferred_in"] += 1
                if p.get("cancel_state") == "requested":
                    buckets["cancel_pending"] += 1
                if p.get("transfer_state") == "cancel_accepted_pending_destination":
                    buckets["cancel_accepted_pending_destination"] += 1
                if p["status"] == "available":
                    buckets["available_to_allocate"] += 1
                elif p["status"] == "reserved":
                    buckets["reserved_ready"] += 1
                elif p["status"] == "handed_off":
                    buckets["handed_in_transit"] += 1
                elif p["status"] == "signed":
                    buckets["signed"] += 1

            committed_current = self._line_committed_qty(order, line_id)
            if line.get("status") == "active":
                open_to_prepare = self._line_open_qty(order, line)
            else:
                # Superseded/void lines remain queryable for accounting, but
                # the warehouse must not prepare new stock against them.
                open_to_prepare = 0
            matching_available = len(self._matching_pallets(order, line, 10_000)) if line.get("status") == "active" else 0
            return {
                **copy.deepcopy(line),
                "committed_qty": committed_current,
                "promised_qty": self._line_promised_qty(line),
                "open_to_prepare_qty": open_to_prepare,
                "matching_available_pallets": matching_available,
                "buckets": buckets,
                "pallets": pallets,
            }

    def order_summary(self, order: str) -> dict[str, Any]:
        with self.store.lock:
            order_state = self._get_order(order)
            open_to_prepare = 0
            for line_id, line in order_state["lines"].items():
                if line.get("status") == "active":
                    open_to_prepare += self._line_open_qty(order, line)
            order_pallets = [
                p for p in self.state["pallets"].values() if p.get("order") == order
            ]
            waiting_cases = [
                c
                for c in self.state["transfer_cases"].values()
                if c.get("order") == order and c.get("waiting_on")
            ]
            return {
                "order": order,
                "current_revision": order_state.get("current_revision"),
                "open_to_prepare_qty": open_to_prepare,
                "reserved_ready_qty": sum(1 for p in order_pallets if p["status"] == "reserved"),
                "in_transit_qty": sum(1 for p in order_pallets if p["status"] == "handed_off"),
                "signed_qty": sum(1 for p in order_pallets if p["status"] == "signed"),
                "unresolved_pallet_qty": len({c["pallet"] for c in waiting_cases}),
                "unresolved_pallets": sorted({c["pallet"] for c in waiting_cases}),
                "waiting_case_count": len(waiting_cases),
                "open_conflict_count": sum(
                    1
                    for c in self.state["conflicts"]
                    if c.get("status") == "open"
                    and (not c.get("details", {}).get("order") or c["details"].get("order") == order)
                ),
            }

    def warehouse_view(self, order: str) -> dict[str, Any]:
        with self.store.lock:
            order_state = self._get_order(order)
            lines = [self.line_view(order, line_id) for line_id in sorted(order_state["lines"])]
            available_pallets = [
                {
                    "id": p["id"],
                    "sku": p.get("sku"),
                    "grade": p.get("grade"),
                    "site": p.get("site"),
                }
                for p in sorted(self.state["pallets"].values(), key=lambda x: x["id"])
                if p["status"] == "available"
            ]
            return {
                "role": "warehouse",
                "order": order,
                "summary": self.order_summary(order),
                "current_revision": order_state.get("current_revision"),
                "lines": lines,
                "available_pallets": available_pallets,
                "waits": self.waits(order),
            }

    def warehouse_overview(self) -> dict[str, Any]:
        with self.store.lock:
            order_ids = sorted(self.state["orders"])
            return {
                "role": "warehouse",
                "orders": [self.warehouse_view(order_id) for order_id in order_ids],
                "available_pallets": [
                    {
                        "id": p["id"],
                        "sku": p.get("sku"),
                        "grade": p.get("grade"),
                        "site": p.get("site"),
                    }
                    for p in sorted(self.state["pallets"].values(), key=lambda x: x["id"])
                    if p["status"] == "available"
                ],
                "waits": self.waits(),
            }

    def procurement_overview(self) -> dict[str, Any]:
        with self.store.lock:
            return {
                "role": "procurement",
                "orders": [self.order_summary(order_id) for order_id in sorted(self.state["orders"])],
                "waits": self.waits(),
                "conflicts": [c for c in self.state["conflicts"] if c.get("status") == "open"],
                "exchanges": list(self.state["exchanges"].values()),
            }

    def procurement_view(self, order: str) -> dict[str, Any]:
        with self.store.lock:
            order_state = self._get_order(order)
            self.reconcile_transfer_cases(order)
            revisions = [
                copy.deepcopy(rev)
                for rev in sorted(
                    self.state["revisions"].values(), key=lambda x: int(x["revision"])
                )
                if rev.get("order") == order
            ]
            notices = [
                copy.deepcopy(notice)
                for notice in self.state["notices"].values()
                if notice.get("order") == order or not notice.get("order")
            ]
            exchanges = list(self.state["exchanges"].values())
            related_exchange_refs = {n.get("exchange_ref") for n in notices}
            related_exchanges = [
                copy.deepcopy(op)
                for op in exchanges
                if op.get("exchange_ref") in related_exchange_refs
                or str(op.get("business_ref", "")) in {n["notice_ref"] for n in notices}
            ]
            return {
                "role": "procurement",
                "order": copy.deepcopy(order_state),
                "summary": self.order_summary(order),
                "revisions": revisions,
                "bundles": [
                    copy.deepcopy(b)
                    for b in self.state["bundles"].values()
                    if b.get("order") == order
                ],
                "notices": notices,
                "exchanges": related_exchanges,
                "transfer_cases": [
                    copy.deepcopy(c)
                    for c in self.state["transfer_cases"].values()
                    if c.get("order") == order
                ],
                "settlements": [
                    copy.deepcopy(s)
                    for s in self.state["settlements"]
                    if s.get("order") == order
                ],
                "waits": self.waits(order),
                "conflicts": [
                    copy.deepcopy(c)
                    for c in self.state["conflicts"]
                    if c.get("status") == "open"
                ],
            }

    def carrier_view(self) -> dict[str, Any]:
        with self.store.lock:
            return {
                "role": "carrier",
                "handoffs": list(self.state["handoffs"].values()),
                "pallets": [
                    {
                        "id": p["id"],
                        "status": p["status"],
                        "vehicle": p.get("handoff_vehicle"),
                        "handoff_ref": p.get("handoff_ref"),
                        "when": p.get("handoff_at"),
                        "place": p.get("handoff_place"),
                    }
                    for p in self.state["pallets"].values()
                    if p.get("handoff_ref")
                ],
            }

    def effective_notices(self, order: str | None = None) -> list[dict[str, Any]]:
        with self.store.lock:
            result = []
            for notice in self.state["notices"].values():
                if order and notice.get("order") not in (order, None):
                    continue
                pallets = []
                for pallet_id in notice.get("pallets", []):
                    p = self.state["pallets"].get(pallet_id, {})
                    active_ref = p.get("active_notice_ref") or p.get("notice_ref")
                    cancel_state_here = (
                        p.get("cancellation_by_notice", {}) or {}
                    ).get(notice["notice_ref"])
                    if cancel_state_here is None and not notice.get("replacement"):
                        cancel_state_here = p.get("cancel_state")
                    canceled_here = (
                        notice["notice_ref"] != active_ref
                        or cancel_state_here == "accepted"
                    )
                    pallets.append(
                        {
                            "pallet": pallet_id,
                            "currently_receivable_under_this_notice": not canceled_here
                            and notice.get("status") == "accepted",
                            "pallet_status": p.get("status"),
                            "current_line": p.get("line"),
                            "billing_line": p.get("billing_line"),
                            "cancel_state": p.get("cancel_state"),
                        }
                    )
                result.append({**copy.deepcopy(notice), "pallet_status": pallets})
            return result

    def customer_view(self, order: str) -> dict[str, Any]:
        with self.store.lock:
            self.reconcile_transfer_cases(order)
            return {
                "role": "customer",
                "order": order,
                "effective_notices": self.effective_notices(order),
                "waits": self.waits(order),
                "transfer_cases": [
                    copy.deepcopy(c)
                    for c in self.state["transfer_cases"].values()
                    if c.get("order") == order
                ],
            }

    def settlement_report(self, month: str | None = None) -> dict[str, Any]:
        with self.store.lock:
            items = list(self.state["settlements"])
            if month:
                items = [s for s in items if str(s.get("signed_at", "")).startswith(month)]
            by_line: dict[str, dict[str, Any]] = {}
            for item in items:
                key = f"{item.get('order')}#{item.get('line')}"
                bucket = by_line.setdefault(
                    key,
                    {
                        "order": item.get("order"),
                        "line": item.get("line"),
                        "signed_qty": 0,
                        "pallets": [],
                        "signatures": [],
                    },
                )
                bucket["signed_qty"] += int(item.get("counted_qty", 1))
                bucket["pallets"].append(item["pallet"])
                bucket["signatures"].append(item["signature"])
            return {
                "month": month,
                "settlements": items,
                "by_purchase_line": list(by_line.values()),
                "open_transfer_cases": [
                    c for c in self.state["transfer_cases"].values() if c.get("waiting_on")
                ],
            }

    # ------------------------------------------------- exchange convenience
    def sync_exchange(self, exchange_ref: str, peer_url: str | None = None) -> dict[str, Any]:
        from .exchange import sync_exchange as _sync

        return _sync(self, exchange_ref, peer_url)

    def sync_all_exchanges(self, peer_url: str | None = None) -> list[dict[str, Any]]:
        from .exchange import sync_all_exchanges as _sync_all

        return _sync_all(self, peer_url)
