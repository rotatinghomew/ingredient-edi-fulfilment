"""Command-line entry point: ``python -m delivery_service``."""
from __future__ import annotations

import argparse
import os
from pathlib import Path

from .api import run_forever
from .bootstrap import bootstrap_source_records, load_source_records
from .service import DeliveryService


def build_parser() -> argparse.ArgumentParser:
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description="采购行换版后的仓配交货与签收归属服务")
    parser.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"), help="HTTP 监听地址")
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("PORT", "8080")),
        help="HTTP 监听端口",
    )
    parser.add_argument(
        "--state",
        default=os.environ.get(
            "DELIVERY_STATE", str(root / "runtime" / "delivery-state.json")
        ),
        help="持久化状态文件；重启时从这里恢复未查清的交换操作",
    )
    parser.add_argument(
        "--peer",
        "--peer-url",
        dest="peer_url",
        default=os.environ.get("EXCHANGE_PEER_URL", "http://127.0.0.1:8090"),
        help="采购方交换伙伴地址",
    )
    parser.add_argument(
        "--source",
        default=str(root / "data" / "source_records.json"),
        help="本地合成交换记录",
    )
    parser.add_argument(
        "--bootstrap",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="启动时幂等装入 source_records 的基础资料和 PO-8 场景",
    )
    parser.add_argument("--worker-interval", type=float, default=2.0)
    return parser


def main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    service = DeliveryService(args.state, peer_url=args.peer_url)
    if args.bootstrap:
        source_path = Path(args.source)
        if source_path.exists():
            bootstrap_source_records(service, load_source_records(source_path))
    run_forever(
        service,
        host=args.host,
        port=args.port,
        worker_interval=args.worker_interval,
    )


if __name__ == "__main__":
    main()
