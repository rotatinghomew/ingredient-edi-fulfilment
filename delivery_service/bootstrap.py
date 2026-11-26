"""Bootstrap the local synthetic exchange records into a running service."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .service import DeliveryService


def load_source_records(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


def bootstrap_source_records(
    service: DeliveryService,
    data: dict[str, Any],
    *,
    setup_physical_scenario: bool = True,
    queue_registered_exchanges: bool = True,
) -> DeliveryService:
    """Load data/source_records.json in the business order that produced F18.

    The carrier hand-off happened under revision 1.  Revision 2's void and
    successor fragments therefore arrive only after the pallets T01-T03 have
    already been handed to the carrier.
    """
    for pallet in data.get("pallets", []):
        service.add_pallet(
            pallet["id"],
            sku=pallet["sku"],
            grade=pallet["grade"],
            site=pallet["site"],
        )

    old_messages = list(data.get("old_messages", []))
    if old_messages:
        service.ingest_message(old_messages[0], message_format="old")

    if setup_physical_scenario:
        # Reserve exact grade/site matches and then record the complete RUN
        # group hand-off.  T07 remains reserved in the warehouse.
        service.auto_allocate("PO-8")
        for handoff in data.get("carrier", []):
            service.record_handoff(
                list(handoff["pallets"]),
                ref=handoff.get("handoff"),
                vehicle=handoff.get("vehicle"),
                place=handoff.get("place"),
                when=handoff.get("when"),
            )

    if queue_registered_exchanges:
        for ref, item in data.get("exchange", {}).items():
            # Queue in source/registration order.  The ship operation creates
            # A15 from its exact request; the cancel operation links to it.
            service.queue_exchange(ref, item["request"])

    # Later protocol fragments: old void fragment, new successor fragment, r3.
    for message in old_messages[1:]:
        service.ingest_message(message, message_format="old")
    for message in data.get("new_messages", []):
        service.ingest_message(message, message_format="new")

    # Revisions release unhanded old-line reservations; immediately make the
    # replacement lines' warehouse picks concrete where matching pallets exist.
    service.auto_allocate("PO-8")
    service.save()
    return service
