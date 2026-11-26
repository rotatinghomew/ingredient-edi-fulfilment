from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from threading import Thread
from urllib.request import Request, urlopen

from delivery_service import DeliveryService
from delivery_service.api import make_server as make_api_server
from delivery_service.bootstrap import bootstrap_source_records
from delivery_service.errors import ConflictError
from exchange_peer import make_server as make_peer_server

ROOT = Path(__file__).resolve().parents[1]


class DeliveryScenarioTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.state_path = Path(self.temp.name) / "delivery-state.json"
        self.data = json.loads((ROOT / "data" / "source_records.json").read_text("utf-8"))
        self.service = DeliveryService(self.state_path)
        bootstrap_source_records(self.service, self.data)

        self.peer = make_peer_server(self.data["exchange"], 0)
        self.peer_thread = Thread(target=self.peer.serve_forever, kwargs={"poll_interval": 0.01})
        self.peer_thread.start()
        self.peer_url = f"http://127.0.0.1:{self.peer.server_port}"

    def tearDown(self) -> None:
        self.peer.shutdown()
        self.peer.server_close()
        self.peer_thread.join(timeout=2)
        self.temp.cleanup()

    def test_bootstrap_reserves_exact_matches_and_records_complete_group(self) -> None:
        s = self.service.state
        self.assertEqual(s["pallets"]["T01"]["line"], "10")
        self.assertEqual(s["pallets"]["T02"]["line"], "10")
        self.assertEqual(s["pallets"]["T03"]["line"], "11")
        self.assertEqual(s["pallets"]["T07"]["status"], "reserved")
        self.assertEqual(s["pallets"]["T07"]["line"], "65")
        self.assertEqual(s["pallets"]["T08"]["status"], "reserved")
        self.assertEqual(s["pallets"]["T08"]["line"], "22")
        self.assertEqual(s["handoffs"]["F18"]["pallets"], ["T01", "T02", "T03"])

        po = s["orders"]["PO-8"]
        self.assertEqual(po["current_revision"], 3)
        self.assertEqual(po["lines"]["10"]["status"], "superseded")
        self.assertEqual(po["lines"]["60"]["status"], "superseded")
        self.assertEqual(po["lines"]["21"]["site"], "B1")
        self.assertEqual(po["lines"]["22"]["site"], "B3")

    def test_incomplete_group_cannot_be_handed_to_carrier(self) -> None:
        temp = tempfile.TemporaryDirectory()
        try:
            service = DeliveryService(Path(temp.name) / "state.json")
            for pallet in self.data["pallets"]:
                service.add_pallet(pallet["id"], sku=pallet["sku"], grade=pallet["grade"], site=pallet["site"])
            service.ingest_message(self.data["old_messages"][0], message_format="old")
            service.auto_allocate("PO-8")
            with self.assertRaises(Exception) as ctx:
                service.record_handoff(["T01", "T02"], ref="BAD-GROUP")
            self.assertIn("成组", str(ctx.exception))
            handoff = service.record_handoff(["T01", "T02", "T03"], ref="OK-GROUP", place="B1")
            self.assertEqual(handoff["ref"], "OK-GROUP")
        finally:
            temp.cleanup()

    def test_out_of_order_bundle_and_base_are_retained_then_activated(self) -> None:
        service = DeliveryService()
        new_successors = self.data["new_messages"][0]
        void_fragment = self.data["old_messages"][1]
        revision_three = self.data["new_messages"][1]

        service.ingest_message(new_successors, message_format="new")
        self.assertEqual(service.state["revisions"]["PO-8#2"]["status"], "incomplete")
        service.ingest_message(revision_three, message_format="new")
        self.assertEqual(service.state["revisions"]["PO-8#3"]["status"], "awaiting_base")
        service.ingest_message(void_fragment, message_format="old")
        self.assertEqual(service.state["revisions"]["PO-8#2"]["status"], "awaiting_base")
        service.ingest_message(self.data["old_messages"][0], message_format="old")

        self.assertEqual(service.state["revisions"]["PO-8#2"]["status"], "active")
        self.assertEqual(service.state["revisions"]["PO-8#3"]["status"], "active")
        self.assertEqual(service.state["orders"]["PO-8"]["current_revision"], 3)

    def test_identical_identity_redelivery_is_idempotent_but_content_conflict_is_held(self) -> None:
        message = self.data["old_messages"][0]
        service = DeliveryService()
        first = service.ingest_message(message, message_format="old")
        second = service.ingest_message(json.loads(json.dumps(message)), message_format="old")
        self.assertFalse(first["duplicate"])
        self.assertTrue(second["duplicate"])

        changed = json.loads(json.dumps(message))
        changed["LIN"][0]["QTY"] = 99
        with self.assertRaises(ConflictError):
            service.ingest_message(changed, message_format="old")
        self.assertEqual(service.state["conflicts"][-1]["status"], "open")
        self.assertEqual(service.state["orders"]["PO-8"]["lines"]["10"]["qty"], 2)

    def test_lost_503_receipt_restart_and_cancel_settlement_flow(self) -> None:
        # Simulate a process restart after the POST outcome was lost but before
        # the unknown operation was reconciled.
        self.service.mark_exchange_unknown("ship-A15", "simulated send timeout")
        restarted = DeliveryService(self.state_path)
        with self.assertRaises(Exception):
            restarted.create_notice("A16-DUPLICATE", ["T01"], exchange_ref="ship-A16")

        op = restarted.sync_exchange("ship-A15", self.peer_url)
        self.assertEqual(op["status"], "receipted")
        self.assertEqual(restarted.state["notices"]["A15"]["accept_id"], "A15K")

        cancel_op = restarted.sync_exchange("cancel-A15", self.peer_url)
        self.assertEqual(cancel_op["status"], "receipted")

        t01 = restarted.state["pallets"]["T01"]
        t02 = restarted.state["pallets"]["T02"]
        self.assertEqual(t01["status"], "signed")
        self.assertEqual(t01["line"], "10")
        self.assertEqual(t01["billing_line"], "10")
        self.assertEqual(t01["signature"], "S198")
        self.assertEqual(t02["line"], "21")
        self.assertEqual(t02["billing_line"], "21")
        self.assertEqual(t02["origin_line"], "10")
        self.assertEqual(t02["handoff_ref"], "F18")
        self.assertTrue(t02["transport_fact"]["vehicle"] == "V2")

        # Replaying the receipt must neither double-count the signature nor
        # consume the succession capacity twice.
        restarted.apply_receipt("cancel-A15", self.data["exchange"]["cancel-A15"]["receipt"])
        self.assertEqual(len(restarted.state["settlements"]), 1)
        edge = next(e for e in restarted.state["orders"]["PO-8"]["successions"] if e["to_line"] == "21")
        self.assertEqual(restarted._edge_transferred_count(edge["edge_id"]), 1)

        # Replacement-line picks were already reserved when the revised order
        # was bootstrapped. Re-running allocation is idempotent.
        restarted.auto_allocate("PO-8")
        self.assertEqual(restarted.state["pallets"]["T08"]["line"], "22")
        self.assertEqual(restarted.state["pallets"]["T07"]["line"], "65")

        replacement = restarted.create_notice(
            "A15-R21",
            ["T02"],
            protocol="new",
            exchange_ref="ship-A15-R21",
            replacement=True,
        )
        self.assertEqual(replacement["request"]["notice_ref"], "A15-R21")
        self.assertEqual(restarted.state["pallets"]["T02"]["original_notice_ref"], "A15")
        restarted.apply_receipt(
            "ship-A15-R21", {"notice_ref": "A15-R21", "state": "accepted", "accept_id": "R21K"}
        )
        effective = restarted.effective_notices("PO-8")
        new_notice = next(n for n in effective if n["notice_ref"] == "A15-R21")
        self.assertEqual(new_notice["status"], "accepted")
        self.assertTrue(new_notice["pallet_status"][0]["currently_receivable_under_this_notice"])

        warehouse = restarted.warehouse_view("PO-8")
        by_line = {x["line"]: x for x in warehouse["lines"]}
        self.assertEqual(by_line["21"]["open_to_prepare_qty"], 0)
        self.assertEqual(by_line["22"]["buckets"]["reserved_ready"], 1)
        self.assertEqual(by_line["65"]["buckets"]["reserved_ready"], 1)
        self.assertEqual(by_line["11"]["buckets"]["handed_in_transit"], 1)
        self.assertEqual(by_line["10"]["buckets"]["signed"], 1)
        self.assertEqual(by_line["10"]["buckets"]["transferred_out"], 1)

        report = restarted.settlement_report("2026-11")
        line_10 = next(x for x in report["by_purchase_line"] if x["line"] == "10")
        self.assertEqual(line_10["signed_qty"], 1)
        self.assertEqual(line_10["pallets"], ["T01"])
        settlement = report["settlements"][0]
        self.assertEqual(settlement["notice_ref"], "A15")
        self.assertEqual(settlement["site"], "B1")

    def test_same_signature_different_site_is_held_not_accumulated(self) -> None:
        self.service.sync_exchange("ship-A15", self.peer_url)
        self.service.sync_exchange("cancel-A15", self.peer_url)
        with self.assertRaises(ConflictError):
            self.service.register_signature("S198", "T03", "2026-11-28T09:00:00+08:00", site="B9")
        site_conflicts = [c for c in self.service.state["conflicts"] if "signature-site" in c["conflict_key"]]
        self.assertTrue(site_conflicts)
        self.assertEqual(len(self.service.state["settlements"]), 1)

    def test_ambiguous_succession_requires_customer_pallet_confirmation(self) -> None:
        service = DeliveryService()
        old = {
            "UNH": "X-1",
            "BGM": ["O1", 1],
            "LIN": [{"line": "10", "sku": "X", "grade": "A", "site": "S", "QTY": 2}],
        }
        void = {
            "UNH": "X-2",
            "BGM": ["O1", 2],
            "base": 1,
            "bundle": "B1",
            "part": "void",
            "bundle_parts": ["void", "succ"],
            "cancel": ["10"],
        }
        succ = {
            "msg_id": "M-2",
            "order": "O1",
            "revision": 2,
            "base_revision": 1,
            "bundle": "B1",
            "part": "succ",
            "bundle_parts": ["void", "succ"],
            "lines": [
                {"line": "21", "sku": "X", "grade": "A", "site": "S", "qty": 1},
                {"line": "22", "sku": "X", "grade": "A", "site": "S", "qty": 1},
            ],
            "succession": [
                {"from": "10", "to": "21", "amount": 1},
                {"from": "10", "to": "22", "amount": 1},
            ],
        }
        service.ingest_message(old, message_format="old")
        service.add_pallet("P1", sku="X", grade="A", site="S")
        service.add_pallet("P2", sku="X", grade="A", site="S")
        service.allocate("O1", "10", ["P1", "P2"])
        service.record_handoff(["P1", "P2"], ref="H1", place="S", when="2026-11-26T10:00:00+08:00")
        service.queue_exchange("N1", {"ASN_ref": "N1", "site": "S", "pallets": ["P1", "P2"]})
        service.ingest_message(succ, message_format="new")
        service.ingest_message(void, message_format="old")
        service.queue_exchange(
            "cancel-N1", {"notice_ref": "N1", "cancel": ["P1"]}, kind="cancellation"
        )
        service.apply_receipt("N1", {"notice_ref": "N1", "state": "accepted", "accept_id": "N1K"})
        service.apply_receipt("cancel-N1", {"notice_ref": "N1", "accepted_cancel": ["P1"]})

        case = service.state["transfer_cases"]["O1:P1"]
        self.assertEqual(case["state"], "awaiting_reassignment_destination")
        self.assertEqual(service.state["pallets"]["P1"]["line"], "10")
        confirmed = service.confirm_reassignment("P1", "22")
        self.assertEqual(confirmed["to_line"], "22")
        self.assertEqual(service.state["pallets"]["P1"]["line"], "22")
        with self.assertRaises(Exception):
            service.confirm_reassignment("P2", "99")

    def test_splittable_line_only_occupies_actual_commitment(self) -> None:
        service = DeliveryService()
        service.ingest_message(
            {
                "UNH": "S-1",
                "BGM": ["OS", 1],
                "LIN": [{"line": "1", "sku": "X", "grade": "A", "site": "S", "QTY": 5}],
            },
            message_format="old",
        )
        for idx in range(3):
            service.add_pallet(f"P{idx}", sku="X", grade="A", site="S")
        service.commit_quantity("OS", "1", 2)
        result = service.auto_allocate("OS")
        self.assertEqual(result["results"][0]["allocated"], ["P0", "P1"])
        view = service.line_view("OS", "1")
        self.assertEqual(view["promised_qty"], 2)
        self.assertEqual(view["open_to_prepare_qty"], 0)
        self.assertEqual(service.state["pallets"]["P2"]["status"], "available")

    def test_late_void_fragment_applies_to_active_revision(self) -> None:
        service = DeliveryService()
        service.ingest_message(
            {
                "UNH": "O2-1",
                "BGM": ["O2", 1],
                "LIN": [{"line": "10", "sku": "X", "grade": "A", "site": "S", "QTY": 1}],
            },
            message_format="old",
        )
        service.add_pallet("P1", sku="X", grade="A", site="S")
        service.allocate("O2", "10", ["P1"])
        service.ingest_message(
            {
                "msg_id": "M2",
                "order": "O2",
                "revision": 2,
                "base_revision": 1,
                "lines": [{"line": "20", "sku": "Y", "grade": "A", "site": "S", "qty": 1}],
            },
            message_format="new",
        )
        self.assertEqual(service.state["pallets"]["P1"]["status"], "reserved")
        service.ingest_message(
            {"UNH": "O2-2", "BGM": ["O2", 2], "base": 1, "cancel": ["10"]},
            message_format="old",
        )
        self.assertEqual(service.state["orders"]["O2"]["lines"]["10"]["status"], "superseded")
        self.assertEqual(service.state["pallets"]["P1"]["status"], "available")

    def test_http_role_entries_respond(self) -> None:
        server = make_api_server(self.service, "127.0.0.1", 0)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_port}"
            with urlopen(f"{base}/healthz", timeout=2) as response:
                health = json.load(response)
            self.assertEqual(health["status"], "ok")
            with urlopen(f"{base}/api/warehouse/orders/PO-8", timeout=2) as response:
                warehouse = json.load(response)
            self.assertTrue(any(line["line"] == "21" for line in warehouse["lines"]))

            with urlopen(f"{base}/api/warehouse", timeout=2) as response:
                overview = json.load(response)
            self.assertTrue(any(o["order"] == "PO-8" for o in overview["orders"]))
            with urlopen(f"{base}/procurement?order=PO-8", timeout=2) as response:
                procurement = json.load(response)
            self.assertIn("revisions", procurement)

            request = Request(
                f"{base}/api/pallets",
                data=json.dumps({"id": "PX", "sku": "N", "grade": "A", "site": "B1"}).encode(),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(request, timeout=2) as response:
                pallet = json.load(response)
            self.assertEqual(pallet["id"], "PX")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    unittest.main()
