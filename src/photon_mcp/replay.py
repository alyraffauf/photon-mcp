"""Ordered Photon replay. The MCP host owns the durable checkpoint."""

import hashlib
import json
from collections.abc import AsyncGenerator
from contextlib import aclosing, suppress
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from fastmcp_events import Event, EventBatch, EventPoll

from photon_mcp.errors import CursorExpiredError, PhotonError
from photon_mcp.protocol import Object
from photon_mcp.transport import Transport

# Albedo accepts at most 256 KiB, including the JSON-RPC envelope.
_BUDGET = 220 << 10
DOMAINS = ("messageChanged", "chatChanged", "groupChanged", "pollChanged")


def sequence_number(value: object) -> int:
    if (
        isinstance(value, str)
        and len(value) <= 20
        and value.isascii()
        and value.isdecimal()
    ):
        number = int(value)
        if number < 1 << 64:
            return number
    raise PhotonError("Invalid Photon sequence")


@dataclass(frozen=True, slots=True)
class Cursor:
    scope: str
    sequence: int | None = None
    pending: int | None = None
    floor: datetime | None = None

    @classmethod
    def parse(cls, scope: str, raw: str | None) -> Cursor:
        if raw:
            match raw.split(".", 4):
                case ["v1", key, after, pending, *limit] if scope == key:
                    try:
                        position = sequence_number(after)
                        held = sequence_number(pending) if pending else None
                        floor = (
                            datetime.fromisoformat(limit[0]) if limit else None
                        )
                    except PhotonError, ValueError:
                        return cls(scope)
                    if (held is None or held > position) and (
                        floor is None or floor.tzinfo is not None
                    ):
                        return cls(key, position, held, floor)
        return cls(scope)

    def after(
        self, sequence: int, pending: int | None, floor: datetime | None
    ) -> str:
        held = "" if pending is None else str(pending)
        limit = f".{floor.isoformat()}" if floor is not None else ""
        return f"v1.{self.scope}.{sequence}.{held}{limit}"


@dataclass(frozen=True, slots=True)
class Change:
    sequence: int
    domain: str
    value: Object
    timestamp: datetime

    @property
    def event_id(self) -> str:
        # Sequence numbers can repeat after a reset. Include the original
        # nanosecond timestamp and payload, identical on live and replay.
        raw = json.dumps([self.domain, self.value], sort_keys=True)
        digest = hashlib.sha256(raw.encode()).hexdigest()[:24]
        return f"photon-{self.sequence}-{digest}"

    @classmethod
    def parse(cls, frame: Object, sequence: int) -> Change:
        for domain in DOMAINS:
            value = frame.get(domain)
            if isinstance(value, dict):
                timestamp = value.get("occurredAt")
                if isinstance(timestamp, str):
                    return cls(
                        sequence,
                        domain,
                        value,
                        datetime.fromisoformat(timestamp),
                    )
        raise PhotonError("Missing Photon event payload or timestamp")


def scope_id(scope: str, event: str, arguments: Object) -> str:
    raw = json.dumps([scope, event, arguments], sort_keys=True)
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


@dataclass(slots=True)
class Page:
    cursor: Cursor
    limit: int
    floor: datetime | None
    after: int
    head: int = 0
    events: list[Event] = field(default_factory=list)
    size: int = 0
    truncated: bool = False

    @classmethod
    def start(cls, scope: str, poll: EventPoll, now: datetime) -> Page:
        cursor = Cursor.parse(scope, poll.cursor)
        floor = cursor.floor
        if poll.max_age_ms is not None and cursor.sequence is not None:
            # An age extending before year one admits every timestamp.
            floor = None
            with suppress(OverflowError):
                floor = now - timedelta(milliseconds=poll.max_age_ms)
        return cls(
            cursor,
            min(50, poll.max_events or 50),
            floor,
            cursor.sequence or 0,
            truncated=poll.cursor is not None and cursor.sequence is None,
        )

    async def replay(self, api: Transport) -> AsyncGenerator[Change]:
        """Drain to the fixed head. A first poll skips retained history."""
        after = self.cursor.sequence
        fields: Object = {} if after is None else {"afterSequence": str(after)}
        previous = after
        async with aclosing(api.stream("CatchUpEvents", fields)) as frames:
            async for frame in frames:
                if "heartbeat" in frame:
                    continue
                match frame:
                    case {"complete": {"headSequence": raw}}:
                        self.head = sequence_number(raw)
                        if after is not None and self.head < after:
                            raise CursorExpiredError("Photon log has reset")
                        if previous is not None and self.head < previous:
                            raise PhotonError(
                                "Photon replay head moved backward"
                            )
                        return
                sequence = sequence_number(frame.get("sequence"))
                if previous is not None and sequence <= previous:
                    raise PhotonError("Out-of-order Photon event")
                previous = sequence
                if after is not None:
                    yield Change.parse(frame, sequence)
        raise PhotonError("Photon replay ended without a checkpoint")

    def expired(self, change: Change) -> bool:
        if self.floor is None:
            return False
        if change.timestamp < self.floor:
            self.truncated = True
            return True
        return False

    def append(self, change: Change, data: Object, event_id: str) -> bool:
        """Only advance after the occurrence fits, including JSON escaping."""
        size = len(json.dumps(data)) + len(json.dumps(event_id)) + 512
        if size > _BUDGET:
            raise PhotonError("Photon event exceeds the payload limit")
        if len(self.events) >= self.limit or self.size + size > _BUDGET:
            return False
        self.events.append(Event(data, event_id, change.timestamp))
        self.size += size
        self.after = change.sequence
        return True

    def finish(
        self, *, more: bool = False, pending: int | None = None
    ) -> EventBatch:
        position = self.after if more or pending is not None else self.head
        return EventBatch(
            events=self.events,
            # Push sends maxAgeMs on the opening read only.
            cursor=self.cursor.after(
                position, pending, self.floor if more else None
            ),
            truncated=self.truncated,
            has_more=more,
        )
