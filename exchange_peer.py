"""复现合作方交换记录，监听本机端口。"""
import argparse
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Lock
from urllib.parse import urlsplit


def make_server(records, port):
    received = set()
    guard = Lock()

    class Handler(BaseHTTPRequestHandler):
        def send_json(self, status, result):
            payload = json.dumps(result, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def exchange_reference(self, prefix):
            path = urlsplit(self.path).path
            if not path.startswith(prefix):
                return ""
            return path[len(prefix):]

        def do_POST(self):
            ref = self.exchange_reference("/exchange/")
            entry = records.get(ref)
            if entry is None:
                self.send_json(404, {"message": "未登记交换引用"})
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 64 * 1024:
                    raise ValueError("请求体长度无效")
                request = json.loads(self.rfile.read(size))
            except (ValueError, UnicodeError):
                self.send_json(400, {"message": "无法读取交换记录"})
                return
            if request != entry["request"]:
                self.send_json(409, {"message": "记录与登记的引用内容冲突"})
                return
            with guard:
                first = ref not in received
                received.add(ref)
            if first and entry["lost_first_reply"]:
                self.send_json(503, {"message": "暂时无法提供处理结果"})
                return
            self.send_json(200, entry["receipt"])

        def do_GET(self):
            ref = self.exchange_reference("/receipts/")
            with guard:
                known = ref in received
            if not known:
                self.send_json(404, {"message": "接收方没有可查询的记录"})
                return
            self.send_json(200, records[ref]["receipt"])

    return ThreadingHTTPServer(("127.0.0.1", port), Handler)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="合作方交换服务")
    parser.add_argument("--port", type=int, default=8090, help="本地监听端口")
    args = parser.parse_args()
    source = Path(__file__).parent / "data" / "source_records.json"
    with make_server(json.loads(source.read_text())["exchange"], args.port) as server:
        print(f"交换服务监听 127.0.0.1:{server.server_port}", flush=True)
        server.serve_forever()
