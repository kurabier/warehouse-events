"""HTTP: /metrics (Prometheus), /health, POST /admin/pause и /admin/resume (для демо lag)."""
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest


class State:
    def __init__(self):
        self.pause_requested = threading.Event()
        self.kafka_ok = lambda: False
        self.cassandra_ok = lambda: False


def start(port: int, state: State) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def _send(self, code, body: bytes, content_type="application/json"):
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/metrics":
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif self.path == "/health":
                kafka, cassandra = state.kafka_ok(), state.cassandra_ok()
                ok = kafka and cassandra
                body = {"status": "UP" if ok else "DOWN",
                        "kafka": "UP" if kafka else "DOWN",
                        "cassandra": "UP" if cassandra else "DOWN",
                        "paused": state.pause_requested.is_set()}
                self._send(200 if ok else 503, json.dumps(body).encode())
            else:
                self._send(404, b'{"error":"not found"}')

        def do_POST(self):
            if self.path == "/admin/pause":
                state.pause_requested.set()
                self._send(200, b'{"paused":true}')
            elif self.path == "/admin/resume":
                state.pause_requested.clear()
                self._send(200, b'{"paused":false}')
            else:
                self._send(404, b'{"error":"not found"}')

        def log_message(self, *args):  # не засоряем логи запросами Prometheus
            pass

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="http", daemon=True).start()
    return server
