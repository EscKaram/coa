"""HTTP для Prometheus и проб: GET /metrics (формат Prometheus) и GET /health (200 или 503, JSON)."""

import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable

from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

logger = logging.getLogger("consumer.http")

HealthFn = Callable[[], tuple[bool, dict[str, Any]]]


def start_http_server(port: int, health: HealthFn) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 — имя задано BaseHTTPRequestHandler
            path = self.path.split("?", 1)[0]
            if path == "/metrics":
                self._send(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif path == "/health":
                ok, details = health()
                body = json.dumps({"status": "UP" if ok else "DOWN", **details}, ensure_ascii=False, default=str)
                self._send(200 if ok else 503, body.encode(), "application/json")
            else:
                self._send(404, b'{"detail":"not found"}', "application/json")

        def _send(self, status: int, body: bytes, content_type: str) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:  # запросы проб и Prometheus не пишутся в лог
            return

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, name="http", daemon=True).start()
    logger.info("http server started", extra={"port": port, "endpoints": ["/metrics", "/health"]})
    return server
