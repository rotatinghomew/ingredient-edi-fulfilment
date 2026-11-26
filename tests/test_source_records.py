from exchange_peer import make_server

import json
import unittest
from datetime import datetime
from pathlib import Path


class SourceRecordsTest(unittest.TestCase):
    def setUp(self):
        path = Path(__file__).resolve().parents[1] / "data" / "source_records.json"
        self.data = json.loads(path.read_text(encoding="utf-8"))

    def instant(self, value):
        instant = datetime.fromisoformat(value)
        self.assertIsNotNone(instant.utcoffset())
        return instant

    def test_source_documents_agree(self):
        line = self.data["old_messages"][0]["LIN"][0]
        links = self.data["new_messages"][0]["succession"]
        self.assertEqual(sum(x["amount"] for x in links if x["from"] == line["line"]), line["QTY"])
        ref = self.data["exchange"]["cancel-A15"]["receipt"]
        self.assertEqual(set(ref["accepted_cancel"] + ref["refused_cancel"]), {"T01", "T02"})
        self.assertEqual(ref["signed"][0]["pallet"], ref["refused_cancel"][0])
        self.assertEqual(self.data["old_messages"][0]["BGM"][1], self.data["new_messages"][0]["base_revision"])


    def test_receipt_can_be_read_after_missing_response(self):
        from threading import Thread
        from urllib.error import HTTPError
        from urllib.request import Request, urlopen

        records = self.data["exchange"]
        ref, item = next((ref, item) for ref, item in records.items() if item["lost_first_reply"])
        with make_server(records, 0) as server:
            worker = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
            worker.start()
            try:
                endpoint = f"http://127.0.0.1:{server.server_port}"
                with self.assertRaises(HTTPError) as missing:
                    urlopen(f"{endpoint}/receipts/{ref}", timeout=2)
                self.assertEqual(missing.exception.code, 404)
                request = Request(f"{endpoint}/exchange/{ref}",
                                  data=json.dumps(item["request"]).encode("utf-8"),
                                  headers={"Content-Type": "application/json"})
                with self.assertRaises(HTTPError) as unavailable:
                    urlopen(request, timeout=2)
                self.assertEqual(unavailable.exception.code, 503)
                with urlopen(f"{endpoint}/receipts/{ref}", timeout=2) as reply:
                    self.assertEqual(json.load(reply), item["receipt"])
                with urlopen(request, timeout=2) as replay:
                    self.assertEqual(json.load(replay), item["receipt"])
            finally:
                server.shutdown()
                worker.join()
