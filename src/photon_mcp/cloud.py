"""Small, non-redirecting JSON client for Spectrum and Photon setup."""

import asyncio
import json
from dataclasses import dataclass, field
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from urllib.parse import urlsplit

from photon_mcp.errors import AccessDeniedError, PhotonError
from photon_mcp.protocol import Object

_LIMIT = 8 << 20


@dataclass(frozen=True, slots=True)
class Response:
    status: int
    body: object = field(repr=False)
    auth_token: str | None = field(default=None, repr=False)

    def payload(self) -> object:
        if self.status in {401, 403}:
            raise AccessDeniedError("Photon rejected the project credentials")
        if self.status // 100 != 2 or self.body is None:
            raise PhotonError(f"Photon API failed (HTTP {self.status})")
        if isinstance(self.body, dict):
            if self.body.get("succeed") is False or self.body.get("error"):
                raise PhotonError("Photon API reported a failure")
            if self.body.get("data") is not None:
                return self.body["data"]
        return self.body


def _origin(value: str) -> tuple[type[HTTPConnection], str, int | None]:
    try:
        parts = urlsplit(value)
        port = parts.port
    except ValueError:
        raise PhotonError("Invalid Photon API origin") from None
    if (
        not parts.hostname
        or port == 0
        or parts.username is not None
        or any((parts.path.strip("/"), parts.query, parts.fragment))
    ):
        raise PhotonError("Invalid Photon API origin")
    if parts.scheme == "https":
        return HTTPSConnection, parts.hostname, port
    if parts.scheme == "http" and parts.hostname in {
        "localhost",
        "127.0.0.1",
        "::1",
    }:
        return HTTPConnection, parts.hostname, port
    raise PhotonError("Photon APIs require HTTPS")


def canonical_origin(value: str) -> str:
    connection, host, port = _origin(value)
    if ":" in host:
        host = f"[{host}]"
    scheme = "https" if connection is HTTPSConnection else "http"
    suffix = f":{port}" if port and port != connection.default_port else ""
    return f"{scheme}://{host}{suffix}"


def _body(raw: bytes, status: int) -> object:
    try:
        return json.loads(raw) if raw else None
    except ValueError, RecursionError:
        if status // 100 == 2:
            raise
        # Proxies often send HTML or text for rate limits and auth failures.
        return None


class Cloud:
    def __init__(self, origin: str) -> None:
        self.connection, self.host, self.port = _origin(origin)

    async def request(
        self, path: str, auth: str = "", body: Object | None = None
    ) -> Response:
        try:
            return await asyncio.to_thread(self._request, path, auth, body)
        except OSError, HTTPException, ValueError, RecursionError:
            raise PhotonError("Cannot read the Photon API response") from None

    def _request(self, path: str, auth: str, body: Object | None) -> Response:
        headers = {"Authorization": auth} if auth else {}
        data = None
        if body is not None:
            data = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        conn = self.connection(self.host, self.port, timeout=10)
        try:
            conn.request(
                "GET" if data is None else "POST", path, data, headers
            )
            with conn.getresponse() as reply:
                raw = reply.read(_LIMIT + 1)
                if len(raw) > _LIMIT:
                    raise PhotonError("Photon API response exceeds 8 MiB")
                if reply.length:
                    raise PhotonError("Incomplete Photon API response")
                return Response(
                    reply.status,
                    _body(raw, reply.status),
                    reply.getheader("Set-Auth-Token"),
                )
        finally:
            conn.close()


def items(value: object, key: str) -> list[object]:
    if isinstance(value, dict):
        value = value.get(key, value.get("items"))
    if not isinstance(value, list):
        raise PhotonError(f"Invalid Photon {key} list")
    return value
