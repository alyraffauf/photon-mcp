"""MCP Events readers for paired messages and full-account replay."""

import asyncio
import json
from collections.abc import Callable
from contextlib import aclosing
from datetime import datetime
from typing import Literal, Self

from fastmcp_events import EventBatch, EventPoll, EventsExtension
from pydantic import BaseModel
lazy from mcp import MCPError

from photon_mcp.ambient import utc_now
from photon_mcp.connection import Connection
from photon_mcp.errors import (
    AccessDeniedError,
    CursorExpiredError,
    PhotonError,
)
from photon_mcp.inbox import Inbox
from photon_mcp.incoming import Incoming
from photon_mcp.ledger import Ledger
from photon_mcp.protocol import Object
from photon_mcp.replay import Change, Page, scope_id
from photon_mcp.transport import Transport

RECEIVED = "message.received"
CHANGED = "imessage.changed"

type Domain = Literal["message", "chat", "poll", "group"]


def _message_guid(change: Object) -> str | None:
    for detail in change.values():
        match detail:
            case {"message": {"guid": str(guid)}} | {"messageGuid": str(guid)}:
                return guid
    return None


class Changed(BaseModel):
    """A durable Photon change. Use the sequence for cross-domain ordering."""

    domain: Domain
    sequence: str
    chat_guid: str
    is_from_me: bool
    change: Object
    omitted: bool = False
    message_guid: str | None = None
    poll_message_guid: str | None = None

    def for_subscription(
        self,
        *,
        chat_guid: str | None = None,
        domain: Domain | None = None,
        poll_message_guid: str | None = None,
        include_self: bool = False,
    ) -> Self | None:
        if self.is_from_me and not include_self:
            return None
        if chat_guid is not None and self.chat_guid != chat_guid:
            return None
        if domain is not None and self.domain != domain:
            return None
        if (
            poll_message_guid is not None
            and self.poll_message_guid != poll_message_guid
        ):
            return None
        return self

    @classmethod
    def from_change(cls, item: Change, *, limit: int) -> Self:
        change = item.value
        omitted = len(json.dumps(change)) > limit
        return cls.model_validate(
            {
                "domain": item.domain.removesuffix("Changed"),
                "sequence": str(item.sequence),
                "chat_guid": change.get("chatGuid"),
                "is_from_me": change.get("isFromMe", False),
                "message_guid": _message_guid(change),
                "poll_message_guid": change.get("pollMessageGuid"),
                "change": {} if omitted else change,
                "omitted": omitted,
            }
        )


async def _account_page(
    api: Transport, page: Page, poll: EventPoll
) -> EventBatch:
    async with aclosing(page.replay(api)) as stream:
        async for item in stream:
            payload = Changed.from_change(item, limit=160 << 10)
            if (
                payload.for_subscription(**poll.arguments)
                and not page.expired(item)
                and not page.append(item, payload.model_dump(), item.event_id)
            ):
                return page.finish(more=True)
            page.after = item.sequence
    return page.finish()


class Readers:
    def __init__(
        self,
        connection: Connection,
        ledger: Ledger,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self.connection = connection
        self.ledger = ledger
        self.clock = clock

    def register(self, events: EventsExtension, *, account: bool) -> None:
        if self.connection.settings.pair.recipient is not None:
            events.event(RECEIVED)(Incoming)
            events.reader(Incoming)(self.messages)
        if account:
            events.event(CHANGED)(Changed)
            events.reader(Changed)(self.account)

    async def messages(self, poll: EventPoll) -> EventBatch:
        return await self._read(RECEIVED, poll)

    async def account(self, poll: EventPoll) -> EventBatch:
        return await self._read(CHANGED, poll)

    async def _read(self, name: str, poll: EventPoll) -> EventBatch:
        try:
            result = await self._batch(name, poll)
            await asyncio.to_thread(self.connection.settings.check_pairing)
        except AccessDeniedError as error:
            raise MCPError(-32024, str(error)) from None
        except PhotonError as error:
            raise MCPError(-32603, str(error)) from None
        except ValueError:
            raise MCPError(-32603, "Invalid Photon event") from None
        return result

    async def _batch(self, name: str, poll: EventPoll) -> EventBatch:
        scope = scope_id(await self.connection.scope(), name, poll.arguments)
        page = Page.start(scope, poll, self.clock())
        try:
            if name == RECEIVED:
                line = await self.connection.line()
                return await Inbox(line, page).read(self.ledger)
            return await _account_page(await self.connection.api(), page, poll)
        except CursorExpiredError:
            if poll.cursor is None:
                raise
            fresh = await self._batch(
                name, EventPoll(arguments=poll.arguments)
            )
            fresh.truncated = True
            return fresh
