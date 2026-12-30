"""Scripted loopback endpoint for dashboard, Spectrum, and CLI tests."""

import json
from collections import deque
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Thread
from typing import override

from photon_mcp.cloud import Response


@dataclass(frozen=True)
class Request:
    method: str
    path: str
    auth: str | None = None
    body: object = None


@dataclass
class Service:
    origin: str
    requests: list[Request] = field(default_factory=list)


@contextmanager
def service(
    *responses: Response, content_length: int | None = None
) -> Generator[Service]:
    replies = deque(responses)

    class Handler(BaseHTTPRequestHandler):
        @override
        def log_message(self, *args: object, **kwargs: object) -> None:
            pass

        def do_GET(self) -> None:
            size = int(self.headers.get("Content-Length", "0"))
            endpoint.requests.append(
                Request(
                    self.command,
                    self.path,
                    self.headers.get("Authorization"),
                    json.loads(self.rfile.read(size)) if size else None,
                )
            )
            response = replies.popleft() if replies else Response(500, None)
            self.send_response(response.status)
            if content_length is not None:
                self.send_header("Content-Length", str(content_length))
            if response.auth_token:
                self.send_header("Set-Auth-Token", response.auth_token)
            if response.status == 302:
                self.send_header("Location", endpoint.origin + "/redirect")
            self.end_headers()
            if isinstance(response.body, bytes):
                self.wfile.write(response.body)
            elif response.body is not None:
                self.wfile.write(json.dumps(response.body).encode())

        def do_POST(self) -> None:
            self.do_GET()

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        endpoint = Service(f"http://127.0.0.1:{server.server_port}")
        thread = Thread(target=server.serve_forever, args=(0.01,))
        thread.start()
        try:
            yield endpoint
        finally:
            server.shutdown()
            thread.join()
