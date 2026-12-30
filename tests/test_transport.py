"""Observable delivery effects before and after an authenticated gRPC call."""

import asyncio
from contextlib import aclosing

import grpc
import pytest
from photon_service import Failure, Photon

from photon_mcp.config import Settings
from photon_mcp.connection import Connection, Route
from photon_mcp.errors import (
    AccessDeniedError,
    AuthorizationError,
    CursorExpiredError,
    PhotonError,
    RefusedError,
    UncertainError,
)
from photon_mcp.ledger import Ledger
from photon_mcp.outbox import Outbox
from photon_mcp.transport import GrpcTransport


@pytest.mark.parametrize(
    "initial",
    [PhotonError("renewal failed"), "bad\nvalue", asyncio.CancelledError()],
    ids=["temporarily-offline", "invalid-local-token", "renewal-cancelled"],
)
async def test_pre_dispatch_failure_leaves_the_send_key_available(
    photon: Photon, initial: PhotonError | asyncio.CancelledError | str
) -> None:
    settings = photon.settings
    attempts = iter([initial, "local"])

    async def token() -> str:
        value = next(attempts)
        if isinstance(value, BaseException):
            raise value
        return value

    async def open_line(_settings: Settings) -> Route:
        assert settings.ca_file is not None
        transport = GrpcTransport(
            photon.env["PHOTON_ADDRESS"], token, settings.ca_file.read_bytes()
        )
        return Route(transport, shared=True)

    photon.responses["SendTextMessage"] = {"message": {"guid": "sent"}}
    async with aclosing(Connection(settings, open_line)) as connection:
        outbox = Outbox(connection, Ledger(settings))
        error = (
            asyncio.CancelledError
            if isinstance(initial, asyncio.CancelledError)
            else PhotonError
        )
        with pytest.raises(error):
            await outbox.send("hello", key="reminder")
        assert not photon.calls
        assert await outbox.send("hello", key="reminder") == "sent"
    assert [name for name, _ in photon.calls] == ["SendTextMessage"]


async def test_apple_send_error_never_becomes_a_success_receipt(
    photon: Photon,
) -> None:
    photon.responses["SendTextMessage"] = {
        "message": {"guid": "failed", "sendErrorCode": 22}
    }
    for _ in range(2):
        async with aclosing(Connection(photon.settings)) as session:
            outbox = Outbox(session, Ledger(photon.settings))
            with pytest.raises(UncertainError):
                await outbox.send("hello", key="reminder")
    assert [name for name, _ in photon.calls].count("SendTextMessage") == 1


async def test_only_matching_status_and_reason_confirm_refusal(
    photon: Photon,
) -> None:
    invalid = grpc.StatusCode.INVALID_ARGUMENT
    denied = grpc.StatusCode.PERMISSION_DENIED
    expired = grpc.StatusCode.UNAUTHENTICATED
    transient = grpc.StatusCode.UNAVAILABLE
    cases = [
        (invalid, "invalidArgument", RefusedError),
        (grpc.StatusCode.FAILED_PRECONDITION, "invalidArgument", RefusedError),
        (invalid, "unknown", PhotonError),
        (denied, "tokenBlocked", AuthorizationError),
        (expired, "tokenExpired", AuthorizationError),
        (denied, "unknown", AccessDeniedError),
        (transient, "tokenBlocked", PhotonError),
        (grpc.StatusCode.OUT_OF_RANGE, "invalidPage", PhotonError),
    ]
    async with aclosing(Connection(photon.settings)) as connection:
        api = await connection.api()
        for status, reason, expected in cases:
            photon.failures["GetChatCount"] = Failure(status, reason)
            with pytest.raises(PhotonError) as caught:
                await api.unary("GetChatCount", {})
            assert type(caught.value) is expected
            assert "private detail" not in str(caught.value)
        photon.failures["CatchUpEvents"] = Failure(
            grpc.StatusCode.OUT_OF_RANGE, "expired"
        )
        async with aclosing(api.stream("CatchUpEvents", {})) as stream:
            with pytest.raises(CursorExpiredError):
                await anext(stream)


async def test_unknown_request_field_fails_before_dispatch(
    photon: Photon,
) -> None:
    async with aclosing(Connection(photon.settings)) as connection:
        api = await connection.api()
        with pytest.raises(RefusedError):
            await api.unary("GetChatCount", {"unknown": "field"})
    assert not photon.calls
