"""Async TLS gRPC with renewable credentials and bounded response frames."""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Protocol, override

import grpc
from grpc import aio
lazy from anyio.lowlevel import checkpoint_if_cancelled

from photon_mcp.errors import (
    AccessDeniedError,
    AuthorizationError,
    CursorExpiredError,
    PhotonError,
    PreparationCancelledError,
    RefusedError,
)
from photon_mcp.protocol import METHODS, Object, decode, encode

type Token = Callable[[], Awaitable[str]]

_LIMIT = 100 << 20
_OPTIONS = (
    ("grpc.max_receive_message_length", _LIMIT),
    ("grpc.max_send_message_length", _LIMIT),
    ("grpc.enable_retries", 0),
)
_AUTH = {"unauthenticated", "tokenExpired", "tokenBlocked", "unauthorized"}
type Metadata = tuple[tuple[str, str], ...]


class Transport(Protocol):
    async def unary(self, method: str, fields: Object) -> Object: ...

    def stream(
        self, method: str, fields: Object
    ) -> AsyncGenerator[Object]: ...

    async def close(self) -> None: ...


def rpc_error(error: aio.AioRpcError, method: str) -> PhotonError:
    """Never forward server-supplied messages or error context to the model."""
    status = error.code()
    metadata = dict(error.trailing_metadata() or ())
    reason = metadata.get("error-code")
    match status:
        case grpc.StatusCode.OUT_OF_RANGE if method == "CatchUpEvents":
            return CursorExpiredError("Replay cursor is outside retention")
        case (
            grpc.StatusCode.INVALID_ARGUMENT
            | grpc.StatusCode.FAILED_PRECONDITION
        ):
            if reason == "invalidArgument":
                return RefusedError("Photon refused invalid input")
        case (
            grpc.StatusCode.PERMISSION_DENIED | grpc.StatusCode.UNAUTHENTICATED
        ):
            if reason in _AUTH:
                return AuthorizationError("Photon refused authorization")
            return AccessDeniedError("Photon denied access")
    return PhotonError(f"Photon request failed ({status.name})")


class GrpcTransport(Transport):
    def __init__(
        self, endpoint: str, token: Token, ca: bytes | None = None
    ) -> None:
        self.token = token
        self.channel = aio.secure_channel(
            endpoint,
            grpc.ssl_channel_credentials(root_certificates=ca),
            options=_OPTIONS,
        )

    async def _metadata(self) -> Metadata:
        token = await self.token()
        if not token or not token.isascii() or not token.isprintable():
            raise AccessDeniedError("Invalid Photon token")
        return (("authorization", f"Bearer {token}"),)

    @override
    async def unary(self, method: str, fields: Object) -> Object:
        rpc = METHODS[method]
        call: aio.UnaryUnaryMultiCallable[bytes, bytes] = (
            self.channel.unary_unary(
                f"/{rpc.containing_service.full_name}/{method}"
            )
        )
        # The server cannot have delivered a write until we dispatch it.
        # After that point only an explicit refusal allows a safe retry.
        try:
            body = encode(rpc.input_type, fields)
            metadata = await self._metadata()
        except asyncio.CancelledError as error:
            raise PreparationCancelledError(*error.args) from error
        except AccessDeniedError as error:
            raise AuthorizationError(str(error)) from None
        except PhotonError as error:
            raise RefusedError(str(error)) from None
        try:
            result = await call(body, metadata=metadata, timeout=15)
        except asyncio.CancelledError:
            # grpc.aio replaces the cancellation raised by the MCP request
            # scope. Let AnyIO restore it so the server can keep serving.
            await checkpoint_if_cancelled()
            raise
        except aio.AioRpcError as error:
            raise rpc_error(error, method) from None
        return decode(rpc.output_type, result)

    @override
    async def stream(
        self, method: str, fields: Object
    ) -> AsyncGenerator[Object]:
        rpc = METHODS[method]
        subscribe: aio.UnaryStreamMultiCallable[bytes, bytes] = (
            self.channel.unary_stream(
                f"/{rpc.containing_service.full_name}/{method}"
            )
        )
        timeout = (
            30 if method in {"CatchUpEvents", "DownloadAttachment"} else None
        )
        call = subscribe(
            encode(rpc.input_type, fields),
            metadata=await self._metadata(),
            timeout=timeout,
        )
        try:
            async for raw in call:
                yield decode(rpc.output_type, raw)
        except aio.AioRpcError as error:
            raise rpc_error(error, method) from None
        finally:
            call.cancel()

    @override
    async def close(self) -> None:
        await self.channel.close()
