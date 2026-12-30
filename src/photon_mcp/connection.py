"""Open the account once and resolve its direct chat only when needed."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass

from photon_mcp.cloud import Cloud
from photon_mcp.config import Advanced, Settings
from photon_mcp.errors import (
    PhotonError,
    PreparationCancelledError,
    RefusedError,
)
from photon_mcp.ledger import Ledger
from photon_mcp.spectrum import Spectrum
from photon_mcp.transport import GrpcTransport, Transport

IMESSAGE = "CHAT_SERVICE_TYPE_IMESSAGE"


@dataclass(frozen=True, slots=True)
class Line:
    api: Transport
    chat: str
    recipient: str
    assigned: str | None = None


async def _chat(api: Transport, recipient: str) -> str:
    result = await api.unary(
        "CreateChat", {"addresses": [recipient], "service": IMESSAGE}
    )
    match result:
        case {
            "chat": {
                "guid": str(guid),
                "service": service,
                "isGroup": False,
                **details,
            }
        } if service == IMESSAGE and guid:
            if _matches(guid, details, recipient):
                return guid
    raise PhotonError("Expected a direct iMessage chat for this recipient")


def _matches(guid: str, chat: Mapping[object, object], recipient: str) -> bool:
    expected = recipient.casefold()
    identifier = chat.get("chatIdentifier")
    if chat.get("groupId") or (
        identifier is not None and str(identifier).casefold() != expected
    ):
        return False
    guid = guid.casefold()
    direct = guid.startswith(("any;-;", "imessage;-;"))
    if direct and guid.partition(";-;")[2] != expected:
        return False
    match chat.get("participants", []):
        case []:
            return direct or identifier is not None
        case [{"address": str(sender), "service": service}]:
            return sender.casefold() == expected and service == IMESSAGE
        case _:
            return False


@dataclass(frozen=True, slots=True)
class Route:
    api: Transport
    shared: bool = False
    assigned: str | None = None


async def connect(settings: Settings) -> Route:
    pair = settings.pair
    spectrum = None
    shared = False
    if isinstance(pair, Advanced):
        endpoint = pair.endpoint
    else:
        spectrum = Spectrum(pair, Cloud(settings.spectrum))
        instance = await spectrum.resolve()
        if settings.discovers_line:
            await asyncio.to_thread(Ledger(settings).bind, spectrum.assigned)
        if instance is None:
            endpoint = settings.shared
            shared = True
        else:
            endpoint = f"{instance}.imsg.photon.codes:443"

    async def token() -> str:
        if spectrum is not None:
            value = await spectrum.token()
        else:
            assert isinstance(pair, Advanced)
            value = pair.token.get_secret_value()
        await asyncio.to_thread(settings.check_pairing)
        return value

    ca = None
    if settings.ca_file:
        try:
            ca = await asyncio.to_thread(settings.ca_file.read_bytes)
        except OSError:
            raise PhotonError(
                "Could not load Photon CA certificates"
            ) from None
    return Route(
        GrpcTransport(endpoint, token, ca),
        shared=shared,
        assigned=spectrum.assigned if spectrum else None,
    )


type Connector = Callable[[Settings], Awaitable[Route]]


class Connection:
    def __init__(
        self, settings: Settings, connector: Connector = connect
    ) -> None:
        self.settings = settings
        self._connect = connector
        self._lock = asyncio.Lock()
        self._typing_lock = asyncio.Lock()
        self._route: Route | None = None
        self._line: Line | None = None
        self._typing = False

    async def _resolve(self) -> Route:
        await asyncio.to_thread(self.settings.check_pairing)
        if self._route is None:
            self._route = await self._connect(self.settings)
        return self._route

    async def api(self) -> Transport:
        async with self._lock:
            return (await self._resolve()).api

    async def scope(self) -> str:
        async with self._lock:
            route = await self._resolve()
            return self.settings.scope_for(route.assigned)

    async def line(self) -> Line:
        recipient = self.settings.pair.recipient
        if recipient is None:
            raise PhotonError("No paired iMessage recipient")
        async with self._lock:
            route = await self._resolve()
            if self._line is None:
                chat = (
                    f"any;-;{recipient}"
                    if route.shared
                    else await _chat(route.api, recipient)
                )
                self._line = Line(route.api, chat, recipient, route.assigned)
            return self._line

    async def typing(self, *, active: bool) -> None:
        async with self._typing_lock:
            await self._set_typing(active=active)

    async def _set_typing(self, *, active: bool) -> None:
        line = await self.line()
        # Unless Photon refuses, a lost reply may leave the indicator on.
        # Only a confirmed stop clears that obligation.
        previous = self._typing
        self._typing = previous or active
        try:
            await line.api.unary(
                "SetTyping", {"chatGuid": line.chat, "isTyping": active}
            )
        except RefusedError, PreparationCancelledError:
            self._typing = previous
            raise
        self._typing = active

    async def stop_typing(self) -> None:
        # A reply can finish while the activation RPC is still pending.
        async with self._typing_lock:
            if self._typing:
                await self._set_typing(active=False)

    async def aclose(self) -> None:
        with suppress(PhotonError, TimeoutError):
            async with asyncio.timeout(2):
                await self.stop_typing()
        if self._route is None:
            return
        await self._route.api.close()
        self._route = None
        self._line = None
        self._typing = False
