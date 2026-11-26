"""Outbound exchange transport and restart-safe receipt synchronization."""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from threading import Event, Thread
from typing import Any

from .errors import ConflictError


class TransportUncertain(RuntimeError):
    """The HTTP outcome is unknown; the peer may already have processed it."""


class HttpTransport:
    def __init__(self, timeout: float = 3.0) -> None:
        self.timeout = timeout

    def _read_json(self, response: Any) -> Any:
        raw = response.read()
        if not raw:
            return {}
        return json.loads(raw.decode("utf-8"))

    def get_json(self, url: str) -> tuple[int, Any]:
        req = urllib.request.Request(url, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as response:
                return response.status, self._read_json(response)
        except urllib.error.HTTPError as exc:
            try:
                return exc.code, self._read_json(exc)
            except Exception:
                return exc.code, {}
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise TransportUncertain(str(exc)) from exc

    def post_json(self, url: str, payload: dict[str, Any]) -> tuple[int, Any]:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            method="POST",
            headers={"Content-Type": "application/json; charset=utf-8"},
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as response:
                return response.status, self._read_json(response)
        except urllib.error.HTTPError as exc:
            try:
                return exc.code, self._read_json(exc)
            except Exception:
                return exc.code, {}
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            raise TransportUncertain(str(exc)) from exc


def _quote(ref: str) -> str:
    return urllib.parse.quote(ref, safe="")


def sync_exchange(service: Any, exchange_ref: str, peer_url: str | None = None) -> dict[str, Any]:
    """Resolve one exchange operation using GET-before-POST recovery.

    A restarted service must not send a new business reference when an old POST
    timed out or returned 503.  We first query the receipt endpoint; only a
    definitive 404 permits posting the *same* request again.
    """
    with service.store.lock:
        op = service.state["exchanges"].get(exchange_ref)
        if not op:
            from .errors import NotFoundError

            raise NotFoundError("未找到交换操作", details={"exchange_ref": exchange_ref})
        if op.get("status") == "receipted" and op.get("receipt"):
            return dict(op)
        base = (peer_url or service.state["config"].get("peer_url") or "").rstrip("/")
        if not base:
            from .errors import ValidationError

            raise ValidationError("未配置交换伙伴地址 peer_url")
        transport = service.transport or HttpTransport()
        request_body = dict(op["request"])

    receipt_url = f"{base}/receipts/{_quote(exchange_ref)}"
    try:
        status, receipt = transport.get_json(receipt_url)
    except TransportUncertain as exc:
        return service.mark_exchange_unknown(
            exchange_ref, f"查询回执失败，对端可能已受理: {exc}"
        )

    if status == 200 and isinstance(receipt, dict):
        return service.apply_receipt(exchange_ref, receipt, source="receipt_query")

    if status not in (404,):
        service.mark_exchange_unknown(
            exchange_ref, f"回执查询返回非预期状态 {status}", http_status=status
        )
        return service.state["exchanges"][exchange_ref]

    # Peer explicitly has no receipt record. Re-POST the identical request.
    with service.store.lock:
        op = service.state["exchanges"][exchange_ref]
        op["attempts"] = int(op.get("attempts", 0)) + 1
        op["updated_at"] = service.now()
        service.save()

    exchange_url = f"{base}/exchange/{_quote(exchange_ref)}"
    try:
        post_status, body = transport.post_json(exchange_url, request_body)
    except TransportUncertain as exc:
        service.mark_exchange_unknown(
            exchange_ref, f"发送结果不确定，禁止按新预告重发: {exc}"
        )
        # The request may have reached the peer despite a timeout.
        try:
            status, receipt = transport.get_json(receipt_url)
            if status == 200 and isinstance(receipt, dict):
                return service.apply_receipt(exchange_ref, receipt, source="post_timeout_query")
        except TransportUncertain:
            pass
        return service.state["exchanges"][exchange_ref]

    if post_status == 200 and isinstance(body, dict):
        return service.apply_receipt(exchange_ref, body, source="post_response")

    if post_status == 503:
        service.mark_exchange_unknown(
            exchange_ref,
            "对端返回 503；交换记录可能已经留下，先查回执而不是新建预告",
            http_status=503,
        )
        try:
            status, receipt = transport.get_json(receipt_url)
            if status == 200 and isinstance(receipt, dict):
                return service.apply_receipt(exchange_ref, receipt, source="503_receipt_query")
        except TransportUncertain as exc:
            service.state["exchanges"][exchange_ref]["last_error"] = str(exc)
            service.save()
        return service.state["exchanges"][exchange_ref]

    if post_status == 409:
        with service.store.lock:
            op = service.state["exchanges"][exchange_ref]
            op["status"] = "conflict"
            op["last_http_status"] = 409
            op["last_error"] = "对端登记的引用请求内容冲突"
            service._conflict(
                f"peer-exchange-conflict:{exchange_ref}",
                "交换伙伴报告引用内容冲突，需对方确认",
                {"exchange_ref": exchange_ref, "peer_response": body},
            )
            service.save()
        raise ConflictError("交换伙伴返回 409", details={"exchange_ref": exchange_ref})

    with service.store.lock:
        op = service.state["exchanges"][exchange_ref]
        op["status"] = "retryable_error"
        op["last_http_status"] = post_status
        op["last_error"] = f"交换接口返回状态 {post_status}: {body}"
        service.save()
    return op


def sync_all_exchanges(service: Any, peer_url: str | None = None) -> list[dict[str, Any]]:
    with service.store.lock:
        refs = [
            ref
            for ref, op in service.state["exchanges"].items()
            if op.get("status") != "receipted"
        ]
    results = []
    for ref in refs:
        try:
            results.append(sync_exchange(service, ref, peer_url))
        except Exception as exc:  # A background loop must stay alive.
            with service.store.lock:
                op = service.state["exchanges"].get(ref)
                if op:
                    op["last_error"] = f"{type(exc).__name__}: {exc}"
                    op["updated_at"] = service.now()
                    service.save()
            results.append({"exchange_ref": ref, "status": "error", "error": str(exc)})
    return results


class ExchangeWorker:
    def __init__(
        self,
        service: Any,
        *,
        interval_seconds: float = 2.0,
        peer_url: str | None = None,
    ) -> None:
        self.service = service
        self.interval = interval_seconds
        self.peer_url = peer_url
        self._stop = Event()
        self._thread: Thread | None = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = Thread(target=self._run, name="exchange-worker", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        # Recover persisted unknown/queued operations immediately on restart.
        while not self._stop.is_set():
            try:
                sync_all_exchanges(self.service, self.peer_url)
            except Exception:
                # sync_all already records per-reference errors; this is a guard.
                pass
            self._stop.wait(self.interval)

    def stop(self, timeout: float = 2.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)
