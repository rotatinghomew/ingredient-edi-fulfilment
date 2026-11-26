"""Persistent JSON state for the delivery service.

The state file is written atomically so that a process restart never observes a
partially written document.  The service keeps all mutating operations behind
one re-entrant lock; HTTP workers can therefore share one instance safely.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
from pathlib import Path
from typing import Any


def default_state() -> dict[str, Any]:
    return {
        "version": 1,
        "messages": {},
        "conflicts": [],
        "bundles": {},
        "revisions": {},
        "orders": {},
        "pallets": {},
        "allocations": {},
        "handoffs": {},
        "notices": {},
        "exchanges": {},
        "signatures": {},
        "signature_index": {},
        "settlements": [],
        "transfers": [],
        "transfer_cases": {},
        "events": [],
        "config": {"peer_url": ""},
    }


class JsonStore:
    def __init__(self, path: str | os.PathLike[str] | None = None) -> None:
        self.path = Path(path) if path else None
        self.lock = threading.RLock()
        self.state = default_state()
        if self.path and self.path.exists():
            self.state = json.loads(self.path.read_text(encoding="utf-8"))
            # Be tolerant of older/minimal persisted documents.
            merged = default_state()
            merged.update(self.state)
            self.state = merged

    def save(self) -> None:
        if self.path is None:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{self.path.name}.", suffix=".tmp", dir=str(self.path.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(self.state, handle, ensure_ascii=False, indent=2, sort_keys=True)
                handle.write("\n")
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self.path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except FileNotFoundError:
                pass
            raise

    def reset(self) -> None:
        with self.lock:
            self.state = default_state()
            self.save()
