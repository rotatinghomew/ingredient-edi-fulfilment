#!/usr/bin/env python3
"""Convenience application factory and CLI entry point."""
from __future__ import annotations

from typing import Any

from delivery_service.__main__ import main
from delivery_service.api import make_server
from delivery_service.service import DeliveryService


def create_server(
    state_path: str | None = None,
    *,
    peer_url: str | None = None,
    host: str = "127.0.0.1",
    port: int = 0,
    service: DeliveryService | None = None,
) -> Any:
    """Create the JSON HTTP server without starting its background worker."""
    service = service or DeliveryService(state_path, peer_url=peer_url)
    return make_server(service, host, port)


if __name__ == "__main__":
    main()
