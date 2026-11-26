"""JSON HTTP entry points for warehouse, procurement/customer and carrier."""
from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from .errors import DeliveryError
from .exchange import ExchangeWorker


def make_server(service: Any, host: str = "127.0.0.1", port: int = 0) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        server_version = "DeliveryService/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:
            # Tests can still assert via behavior; keep normal test output quiet.
            if getattr(service, "http_log", False):
                super().log_message(fmt, *args)

        def send_json(self, status: int, payload: Any) -> None:
            body = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def read_json(self) -> dict[str, Any]:
            try:
                size = int(self.headers.get("Content-Length", "0"))
            except ValueError as exc:
                raise DeliveryError("无效 Content-Length") from exc
            if size <= 0 or size > 2 * 1024 * 1024:
                raise DeliveryError("请求体长度无效")
            try:
                value = json.loads(self.rfile.read(size).decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError) as exc:
                raise DeliveryError("请求体不是有效 JSON") from exc
            if not isinstance(value, dict):
                raise DeliveryError("请求体必须是 JSON 对象")
            return value

        def do_GET(self) -> None:  # noqa: N802
            try:
                parsed = urlsplit(self.path)
                path = parsed.path.rstrip("/") or "/"
                query = parse_qs(parsed.query)
                order = query.get("order", [None])[0]
                month = query.get("month", [None])[0]

                if path == "/healthz":
                    self.send_json(200, service.health())
                elif path == "/":
                    self.send_json(200, self.index())
                elif path == "/api/pallets":
                    self.send_json(200, list(service.state["pallets"].values()))
                elif path in {"/api/warehouse", "/warehouse"}:
                    if not order:
                        self.send_json(200, service.warehouse_overview())
                    else:
                        self.send_json(200, service.warehouse_view(order))
                elif path in {"/api/procurement", "/procurement"}:
                    if not order:
                        self.send_json(200, service.procurement_overview())
                    else:
                        self.send_json(200, service.procurement_view(order))
                elif path in {"/api/customer", "/customer"}:
                    if not order:
                        self.send_json(
                            200,
                            {
                                "role": "customer",
                                "hint": "Add ?order=PO-8 or use /api/customer/orders/PO-8",
                                "orders": sorted(service.state["orders"]),
                            },
                        )
                    else:
                        self.send_json(200, service.customer_view(order))
                elif path in {"/carrier", "/api/carrier"}:
                    self.send_json(200, service.carrier_view())
                elif path in {"/api/handoffs", "/carrier/handoffs", "/api/carrier/handoffs"}:
                    self.send_json(200, service.carrier_view())
                elif path == "/api/exchanges":
                    self.send_json(200, list(service.state["exchanges"].values()))
                elif path == "/api/notices":
                    self.send_json(200, service.effective_notices(order))
                elif path in {"/api/notices/effective", "/customer/notices"}:
                    self.send_json(200, service.effective_notices(order))
                elif path == "/api/waits":
                    self.send_json(200, service.waits(order))
                elif path == "/api/reports/settlement":
                    self.send_json(200, service.settlement_report(month))
                elif path.startswith("/api/exchanges/"):
                    ref = unquote(path.rsplit("/", 1)[-1])
                    op = service.state["exchanges"].get(ref)
                    if not op:
                        from .errors import NotFoundError

                        raise NotFoundError("未找到交换操作", details={"ref": ref})
                    self.send_json(200, op)
                elif path.startswith("/api/warehouse/orders/") or path.startswith("/warehouse/"):
                    order_id = unquote(path.rsplit("/", 1)[-1])
                    self.send_json(200, service.warehouse_view(order_id))
                elif path.startswith("/api/procurement/orders/") or path.startswith("/procurement/"):
                    order_id = unquote(path.rsplit("/", 1)[-1])
                    self.send_json(200, service.procurement_view(order_id))
                elif path.startswith("/api/customer/orders/") and path.endswith("/notices"):
                    order_id = unquote(path.split("/")[4])
                    self.send_json(200, service.effective_notices(order_id))
                elif path.startswith("/api/customer/orders/"):
                    order_id = unquote(path.rsplit("/", 1)[-1])
                    self.send_json(200, service.customer_view(order_id))
                elif path.startswith("/customer/") and not path == "/customer/notices":
                    order_id = unquote(path.rsplit("/", 1)[-1])
                    self.send_json(200, service.customer_view(order_id))
                elif path.startswith("/api/orders/"):
                    order_id = unquote(path.rsplit("/", 1)[-1])
                    self.send_json(200, service.procurement_view(order_id))
                else:
                    self.send_json(404, {"error": "not_found", "path": path})
            except DeliveryError as exc:
                self.send_json(exc.status, {"error": exc.code, "message": exc.message, "details": exc.details})
            except (KeyError, TypeError, ValueError) as exc:
                self.send_json(422, {"error": "invalid_request", "message": str(exc)})
            except Exception as exc:  # pragma: no cover - HTTP boundary guard
                self.send_json(500, {"error": "internal_error", "message": str(exc)})

        def do_POST(self) -> None:  # noqa: N802
            try:
                parsed = urlsplit(self.path)
                path = parsed.path.rstrip("/")
                body = self.read_json()
                result = self.dispatch_post(path, body)
                status = 201 if path in {"/api/pallets", "/api/handoffs", "/api/notices"} else 200
                self.send_json(status, result)
            except DeliveryError as exc:
                self.send_json(exc.status, {"error": exc.code, "message": exc.message, "details": exc.details})
            except (KeyError, TypeError, ValueError) as exc:
                self.send_json(422, {"error": "invalid_request", "message": str(exc)})
            except Exception as exc:  # pragma: no cover - HTTP boundary guard
                self.send_json(500, {"error": "internal_error", "message": str(exc)})

        def dispatch_post(self, path: str, body: dict[str, Any]) -> Any:
            if path == "/api/messages":
                payload = body.get("message") if isinstance(body.get("message"), dict) else body
                return service.ingest_message(
                    payload,
                    message_format=body.get("format") or body.get("message_format"),
                    sender=body.get("sender", "HTTP"),
                )
            if path == "/api/pallets":
                return service.add_pallet(
                    str(body["id"]),
                    sku=body["sku"],
                    grade=body["grade"],
                    site=body["site"],
                    **{k: v for k, v in body.items() if k not in {"id", "sku", "grade", "site"}},
                )
            if path == "/api/commitments":
                return service.commit_quantity(
                    body["order"],
                    str(body["line"]),
                    int(body["qty"]),
                    due_date=body.get("due_date"),
                    note=body.get("note"),
                )
            if path.endswith("/commit") and "/api/orders/" in path:
                order_id = unquote(path.split("/")[3])
                return service.commit_quantity(
                    order_id,
                    str(body["line"]),
                    int(body["qty"]),
                    due_date=body.get("due_date"),
                    note=body.get("note"),
                )
            if path == "/api/allocate":
                if body.get("line"):
                    return service.allocate(
                        body["order"],
                        str(body["line"]),
                        body.get("pallet_ids"),
                        body.get("qty"),
                    )
                return service.auto_allocate(body["order"])
            if path.endswith("/allocate") and "/api/orders/" in path:
                order_id = unquote(path.split("/")[3])
                if body.get("line"):
                    return service.allocate(
                        order_id,
                        str(body["line"]),
                        body.get("pallet_ids"),
                        body.get("qty"),
                    )
                return service.auto_allocate(order_id)
            if path.startswith("/api/pallets/") and path.endswith("/release"):
                pallet_id = unquote(path.split("/")[3])
                return service.release_pallet(pallet_id, body.get("reason", "manual_release"))
            if path == "/api/handoffs":
                return service.record_handoff(
                    body["pallets"],
                    ref=body.get("ref") or body.get("handoff"),
                    vehicle=body.get("vehicle"),
                    place=body.get("place"),
                    when=body.get("when"),
                )
            if path == "/api/notices":
                return service.create_notice(
                    body["notice_ref"],
                    body["pallets"],
                    site=body.get("site"),
                    protocol=body.get("protocol", "old"),
                    exchange_ref=body.get("exchange_ref"),
                    replacement=bool(body.get("replacement", False)),
                )
            if path == "/api/cancellations":
                return service.request_cancellation(
                    body["notice_ref"],
                    body["pallets"],
                    exchange_ref=body.get("exchange_ref"),
                    request=body.get("request"),
                )
            if path == "/api/exchanges":
                return service.queue_exchange(
                    body["exchange_ref"],
                    body["request"],
                    kind=body.get("kind"),
                    business_ref=body.get("business_ref"),
                )
            if path == "/api/transfers/confirm":
                return service.confirm_reassignment(
                    body["pallet"],
                    str(body["to_line"]),
                    exchange_ref=body.get("exchange_ref"),
                    customer_confirmed=bool(body.get("customer_confirmed", True)),
                )
            if path == "/api/admin/sync":
                return {"results": service.sync_all_exchanges(body.get("peer_url"))}
            if path.startswith("/api/exchanges/") and path.endswith("/sync"):
                ref = unquote(path.split("/")[3])
                return service.sync_exchange(ref, body.get("peer_url"))
            if path.startswith("/api/receipts/"):
                ref = unquote(path.split("/")[3])
                return service.apply_receipt(ref, body, source="http_receipt")
            if path.startswith("/api/conflicts/") and path.endswith("/resolve"):
                conflict_id = unquote(path.split("/")[3])
                return service.resolve_conflict(conflict_id, body.get("resolution", "confirmed"))
            raise DeliveryError(f"未知 POST 路径: {path}")

        def index(self) -> dict[str, Any]:
            return {
                "service": "purchase-revision delivery service",
                "entries": {
                    "health": "/healthz",
                    "warehouse_order": "/api/warehouse/orders/PO-8",
                    "procurement_order": "/api/procurement/orders/PO-8",
                    "carrier": "/carrier/handoffs",
                    "effective_notices": "/api/notices/effective?order=PO-8",
                    "settlement": "/api/reports/settlement?month=2026-11",
                    "waits": "/api/waits?order=PO-8",
                    "messages": "POST /api/messages",
                    "allocate": "POST /api/orders/PO-8/allocate",
                    "handoffs": "POST /api/handoffs",
                    "exchanges": "POST /api/exchanges then /api/exchanges/{ref}/sync",
                },
            }

    return ThreadingHTTPServer((host, port), Handler)


def run_forever(
    service: Any,
    *,
    host: str = "127.0.0.1",
    port: int = 8080,
    worker_interval: float = 2.0,
) -> None:
    server = make_server(service, host, port)
    worker = ExchangeWorker(service, interval_seconds=worker_interval)
    worker.start()
    print(f"交付服务监听 http://{host}:{server.server_port}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        worker.stop()
        server.shutdown()
        server.server_close()
