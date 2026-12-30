"""Opt-in, low-latency feeds. Durable consumers use imessage.changed."""

import asyncio
import json
from contextlib import aclosing
from dataclasses import dataclass, field
from datetime import datetime
from typing import Self, override

from fastmcp_events import EventFeed, EventsExtension
from fastmcp_events.log import InMemoryEventLog, LogRead
from pydantic import BaseModel
lazy from mcp import MCPError

from photon_mcp.connection import Connection
from photon_mcp.errors import AccessDeniedError, PhotonError
from photon_mcp.events import Changed
from photon_mcp.protocol import Object
from photon_mcp.replay import Change, sequence_number


class LiveMessage(Changed):
    """Live message changes. Use imessage.changed for durable replay."""


class LiveGroup(Changed):
    """Live group membership, title and icon changes."""


class LiveChat(Changed):
    """Live chat background, read and archive changes."""


class LivePoll(Changed):
    """Live poll creations, choices and votes."""


class Location(BaseModel):
    """A new location snapshot shared by a friend."""

    source_sequence: str
    location: Object
    omitted: bool = False

    def for_subscription(self, address: str | None = None) -> Self | None:
        if address is None or address == self.location.get("address"):
            return self
        return None


_FEEDS = frozendict(
    {
        "message.live": ("SubscribeMessageEvents", LiveMessage),
        "group.live": ("SubscribeGroupEvents", LiveGroup),
        "chat.live": ("SubscribeChatEvents", LiveChat),
        "poll.live": ("SubscribePollEvents", LivePoll),
        "location.updated": ("WatchSharedFriendLocations", Location),
    }
)


@dataclass(slots=True)
class Demand:
    """A short lease shared by push streams and recent polls for one feed."""

    requested: asyncio.Event = field(default_factory=asyncio.Event)
    timeout: asyncio.Timeout | None = None
    until: float = 0
    error: int | None = None

    def renew(self, seconds: float) -> None:
        self.until = asyncio.get_running_loop().time() + seconds
        if self.timeout is None or self.timeout.expired():
            self.requested.set()
        else:
            self.timeout.reschedule(self.until)

    async def wait(self) -> None:
        # A failing source may be restarted after all clients have left.
        while self.until <= asyncio.get_running_loop().time():
            self.requested.clear()
            await self.requested.wait()


class LiveLog(InMemoryEventLog):
    """Keep discovery offline. Only open feeds that have a subscriber."""

    def __init__(
        self, connection: Connection, *, idle_seconds: float = 60
    ) -> None:
        # Even a full buffer fits in one Albedo poll response.
        super().__init__(max_events=24)
        self.connection = connection
        self.idle_seconds = idle_seconds
        self.demand = {name: Demand() for name in _FEEDS}

    def register(self, events: EventsExtension) -> None:
        for name, (method, model) in _FEEDS.items():
            events.event(name)(model)
            self._register_source(events, name, method)

    def _register_source(
        self, events: EventsExtension, name: str, method: str
    ) -> None:
        async def listen(_feed: EventFeed) -> None:
            demand = self.demand[name]
            while True:
                await demand.wait()
                try:
                    async with asyncio.timeout_at(
                        demand.until
                    ) as demand.timeout:
                        await self._consume(events, name, method)
                except TimeoutError:
                    continue
                except ValueError:
                    demand.error = -32603
                    raise PhotonError("Invalid Photon live event") from None
                except PhotonError as error:
                    demand.error = (
                        -32024
                        if isinstance(error, AccessDeniedError)
                        else -32603
                    )
                    raise
                else:
                    return
                finally:
                    demand.timeout = None

        listen.__name__ = method
        events.source(listen)

    async def _consume(
        self, events: EventsExtension, name: str, method: str
    ) -> None:
        api = await self.connection.api()
        _, model = _FEEDS[name]
        async with aclosing(api.stream(method, {})) as frames:
            async for frame in frames:
                self.demand[name].error = None
                if "heartbeat" in frame:
                    continue
                await asyncio.to_thread(self.connection.settings.check_pairing)
                if issubclass(model, Changed):
                    item = Change.parse(
                        frame, sequence_number(frame.get("sequence"))
                    )
                    await events.emit(
                        model.from_change(item, limit=7 << 10),
                        event_id=item.event_id,
                        timestamp=item.timestamp,
                    )
                else:
                    await _location(events, frame)

    async def _renew(self, name: str) -> None:
        try:
            await asyncio.to_thread(self.connection.settings.check_pairing)
        except AccessDeniedError as error:
            raise MCPError(-32024, str(error)) from None
        demand = self.demand[name]
        demand.renew(self.idle_seconds)
        if demand.error is not None:
            raise MCPError(demand.error, "Cannot read Photon live feed")

    @override
    async def head(self, name: str) -> str:
        await self._renew(name)
        return await super().head(name)

    @override
    async def read(self, name: str, cursor: str, *, count: int) -> LogRead:
        await self._renew(name)
        return await super().read(name, cursor, count=count)

    @override
    async def wait(
        self, name: str, cursor: str | None, timeout: float
    ) -> bool:
        # FastMCP handles feed errors during polling, outside the wait.
        # Compare only the buffer position here. read() checks the source.
        if (
            self.demand[name].error is None
            and cursor is not None
            and cursor != await super().head(name)
        ):
            return True
        return await super().wait(name, None, timeout)


async def _location(events: EventsExtension, frame: Object) -> None:
    match frame:
        case {
            "locationUpdated": {
                "sourceSequence": str(sequence),
                "location": dict(location),
            }
        }:
            omitted = len(json.dumps(location)) > 7 << 10
            value = Location(
                source_sequence=sequence,
                location={"address": location.get("address")}
                if omitted
                else location,
                omitted=omitted,
            )
            stamp = location.get("locationTimestamp")
            if stamp is not None and not isinstance(stamp, str):
                raise PhotonError("Invalid location timestamp")
            # Photon resets this sequence on restart. Let FastMCP assign an
            # ID once per observation, stable for the lifetime of the log.
            await events.emit(
                value,
                timestamp=datetime.fromisoformat(stamp) if stamp else None,
            )
        case _:
            raise PhotonError("Invalid location update")
