"""Photon HTTP boundaries against a loopback origin."""

from http.client import HTTPConnection, HTTPSConnection

import pytest
from spectrum_service import Request, service

from photon_mcp.cloud import Cloud, Response, canonical_origin
from photon_mcp.errors import AccessDeniedError, PhotonError


@pytest.mark.parametrize(
    ("origin", "connection", "host", "port"),
    [
        ("https://Api.Example.org/", HTTPSConnection, "api.example.org", None),
        ("http://[::1]:1234", HTTPConnection, "::1", 1234),
        ("http://localhost:4321", HTTPConnection, "localhost", 4321),
    ],
)
def test_api_origin(
    origin: str, connection: type[HTTPConnection], host: str, port: int | None
) -> None:
    api = Cloud(origin)
    assert (api.connection, api.host, api.port) == (connection, host, port)
    assert canonical_origin(origin) == origin.lower().rstrip("/")


@pytest.mark.parametrize(
    "origin",
    [
        "http://example.org",
        "http://localhost.example.org",
        "file:///tmp",
        "https://user@localhost",
        "https://localhost/path",
        "https://localhost?q",
        "https://localhost#frag",
        "https://localhost:65536",
        "https://localhost:0",
        "https://[",
    ],
)
def test_invalid_origin_is_rejected_before_connecting(origin: str) -> None:
    with pytest.raises(PhotonError):
        Cloud(origin)


@pytest.mark.parametrize(
    ("status", "body", "error"),
    [
        (401, None, AccessDeniedError),
        (401, b"private", AccessDeniedError),
        (403, b"<html>private</html>", AccessDeniedError),
        (403, {"error": "private"}, AccessDeniedError),
        (500, {"data": "private"}, PhotonError),
        (204, None, PhotonError),
        (200, {"succeed": False, "data": "private"}, PhotonError),
        (200, {"error": "private"}, PhotonError),
        (200, b"private", PhotonError),
        (302, {"data": "private"}, PhotonError),
    ],
)
async def test_failure_neither_redirects_nor_exposes_the_body(
    status: int,
    body: object,
    error: type[PhotonError],
) -> None:
    with service(Response(status, body)) as api:
        with pytest.raises(error) as result:
            (
                await Cloud(api.origin).request("/test", "Bearer private")
            ).payload()
        assert result.type is error
        assert "private" not in str(result.value)
        assert api.requests == [Request("GET", "/test", "Bearer private")]


async def test_response_limit_counts_raw_bytes_before_decoding() -> None:
    limit = 8 << 20
    payload = b'{"data":false}'.ljust(limit)
    with service(Response(200, payload), Response(200, payload + b" ")) as api:
        client = Cloud(api.origin)
        assert (await client.request("/exact")).payload() is False
        with pytest.raises(PhotonError):
            await client.request("/over")


async def test_complete_json_prefix_is_not_a_complete_http_response() -> None:
    with (
        service(Response(200, b"[]"), content_length=3) as api,
        pytest.raises(PhotonError),
    ):
        await Cloud(api.origin).request("/users")
