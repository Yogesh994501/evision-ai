"""Thread-safe SSE hub, authenticated HTTP dispatcher, and server for Condense containers."""

from __future__ import annotations

import hmac
import json
import queue
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Callable
from urllib.parse import parse_qs, urlparse

from shared.evision_core.monitoring import StreamingMonitor


class StreamHub:
    """Thread-safe SSE client hub pushing live monitoring snapshots."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._clients: list[queue.Queue[str]] = []

    def subscribe(self) -> queue.Queue[str]:
        q: queue.Queue[str] = queue.Queue(maxsize=32)
        with self._lock:
            self._clients.append(q)
        return q

    def unsubscribe(self, q: queue.Queue[str]) -> None:
        with self._lock:
            if q in self._clients:
                self._clients.remove(q)

    def broadcast(self, snapshot: dict[str, Any]) -> None:
        payload = json.dumps(snapshot)
        with self._lock:
            for client_q in list(self._clients):
                if client_q.full():
                    try:
                        client_q.get_nowait()
                    except queue.Empty:
                        pass
                client_q.put_nowait(payload)


def _extract_bearer_or_key(headers: dict[str, str] | None) -> str:
    if not headers:
        return ""
    lowered = {k.lower(): v for k, v in headers.items()}
    auth = lowered.get("authorization", "").strip()
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return lowered.get("x-api-key", "").strip()


class HttpDispatcher:
    """In-process HTTP request dispatcher usable both by ThreadingHTTPServer and tests."""

    def __init__(
        self,
        monitor: StreamingMonitor,
        json_get_routes: dict[str, Callable[[dict[str, list[str]]], tuple[int, str, bytes]]] | None = None,
        json_post_routes: dict[str, Callable[[bytes], tuple[int, dict[str, Any]]]] | None = None,
        auth_token: str = "",
        protected_paths: set[str] | None = None,
    ) -> None:
        self.monitor = monitor
        self.json_get_routes = dict(json_get_routes or {})
        self.json_post_routes = dict(json_post_routes or {})
        self._auth_token = auth_token
        self._protected_paths = set(protected_paths or set())

    def _is_authorized(self, path: str, headers: dict[str, str] | None) -> bool:
        if not self._auth_token or path not in self._protected_paths:
            return True
        supplied = _extract_bearer_or_key(headers)
        if not supplied:
            return False
        return hmac.compare_digest(supplied.encode("utf-8"), self._auth_token.encode("utf-8"))

    def dispatch_get(self, raw_path: str, headers: dict[str, str] | None = None) -> tuple[int, str, bytes]:
        parsed = urlparse(raw_path)
        path = parsed.path
        query = parse_qs(parsed.query)
        if not self._is_authorized(path, headers):
            return HTTPStatus.UNAUTHORIZED, "application/json", json.dumps(
                {"ok": False, "error": "Unauthorized: invalid or missing API token"}
            ).encode("utf-8")
        if path == "/healthz":
            snap = self.monitor.snapshot()
            return HTTPStatus.OK, "application/json", json.dumps(
                {"status": "ok", "service": snap["service"], "connection_status": snap["connection_status"]}
            ).encode("utf-8")
        if path == "/readyz":
            snap = self.monitor.snapshot()
            code = HTTPStatus.OK if snap["ready"] else HTTPStatus.SERVICE_UNAVAILABLE
            return code, "application/json", json.dumps(
                {"status": "ready" if snap["ready"] else "not_ready", **snap}
            ).encode("utf-8")
        if path == "/metrics":
            return HTTPStatus.OK, "application/json", json.dumps(self.monitor.snapshot()).encode("utf-8")
        handler = self.json_get_routes.get(path)
        if handler is not None:
            return handler(query)
        return HTTPStatus.NOT_FOUND, "application/json", json.dumps({"error": "not_found", "path": path}).encode("utf-8")

    def dispatch_post(self, raw_path: str, body: bytes, headers: dict[str, str] | None = None) -> tuple[int, bytes]:
        path = urlparse(raw_path).path
        if not self._is_authorized(path, headers):
            return HTTPStatus.UNAUTHORIZED, json.dumps(
                {"ok": False, "error": "Unauthorized: invalid or missing API token"}
            ).encode("utf-8")
        handler = self.json_post_routes.get(path)
        if handler is None:
            return HTTPStatus.NOT_FOUND, json.dumps({"error": "not_found", "path": path}).encode("utf-8")
        code, resp_dict = handler(body)
        return code, json.dumps(resp_dict).encode("utf-8")


def start_probe_server(
    port: int,
    dispatcher: HttpDispatcher,
    sse_routes: dict[str, Callable[[BaseHTTPRequestHandler], None]] | None = None,
) -> ThreadingHTTPServer:
    """Start daemon HTTP server wired cleanly to HttpDispatcher and optional SSE streams."""
    streams = dict(sse_routes or {})

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(self, status: int, content_type: str, payload: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self) -> None:  # noqa: N802
            path = urlparse(self.path).path
            sse_fn = streams.get(path)
            if sse_fn is not None:
                sse_fn(self)
                return
            hdrs = {k: v for k, v in self.headers.items()}
            status, ctype, raw = dispatcher.dispatch_get(self.path, headers=hdrs)
            self._send_bytes(status, ctype, raw)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(max(0, min(length, 65536)))
            hdrs = {k: v for k, v in self.headers.items()}
            status, raw = dispatcher.dispatch_post(self.path, body, headers=hdrs)
            self._send_bytes(status, "application/json", raw)

    server = ThreadingHTTPServer(("0.0.0.0", port), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True, name=f"http-{port}").start()
    return server
