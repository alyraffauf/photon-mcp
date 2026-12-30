import asyncio
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import override

import pytest
from event_source import NOW, History
from fastmcp_events import EventFeed, EventsExtension
from fastmcp_events.source import Source
from pydantic import SecretStr
lazy from mcp import MCPError

from photon_mcp.config import Advanced, Settings
from photon_mcp.connection import Connection
from photon_mcp.errors import AccessDeniedError, PhotonError
from photon_mcp.live import LiveLog, Location
from photon_mcp.protocol import Object


class Sources(EventsExtension):
    """Allow deterministic restarts without waiting for supervisor backoff."""

    def __init__(self, log: LiveLog) -> None:
        super().__init__(log=log)
        self.listeners: dict[str, Source] = {}

    @override
    def source[T: Source](self, source: T) -> T:
        name = getattr(source, "__name__", None)
        assert isinstance(name, str)
        self.listeners[name] = source
        return super().source(source)


class Broadcast(History):
    def __init__(self, state: Path) -> None:
        super().__init__(state)
        self.log = LiveLog(self.connection)
        self.events = Sources(self.log)
        self.log.register(self.events)
        self.methods: list[str] = []
        self.published = asyncio.Event()
        self.release = asyncio.Event()
        self.stopped = asyncio.Event()

    @override
    async def stream(
        self, method: str, fields: Object
    ) -> AsyncGenerator[Object]:
        assert not fields
        self.methods.append(method)
        try:
            for frame in self.frames:
                if isinstance(frame, PhotonError):
                    raise frame
                yield frame
            self.published.set()
            await self.release.wait()
        finally:
            self.closed += 1
            self.stopped.set()


def edit(sequence: int) -> Object:
    return {
        "sequence": str(sequence),
        "messageChanged": {
            "chatGuid": "chat",
            "occurredAt": NOW.isoformat(),
            "messageEdited": {
                "messageGuid": "m",
                "content": {
                    "text": "x" * (7 << 10) if sequence == 25 else "a"
                },
            },
        },
    }


async def test_subscribers_share_one_bounded_stream_until_idle(
    tmp_path: Path,
) -> None:
    source = Broadcast(tmp_path)
    source.frames = [{"heartbeat": {}}, *(edit(i) for i in range(1, 26))]
    log = source.log
    name = "message.live"
    async with asyncio.timeout(5), source.events.lifespan():
        cursor = await log.head(name)
        await source.published.wait()
        first = await log.read(name, cursor, count=25)
        assert first.truncated and not first.more
        assert [event.data["sequence"] for _, event in first.entries] == [
            str(i) for i in range(2, 26)
        ]
        normal = first.entries[0][1]
        assert normal.data["change"] == edit(2)["messageChanged"]
        oversized = first.entries[-1][1]
        assert oversized.data["omitted"] and not oversized.data["change"]
        assert oversized.data["message_guid"] == "m"
        assert oversized.timestamp == NOW
        assert await log.read(name, cursor, count=25) == first
        assert source.methods == ["SubscribeMessageEvents"]

        log.demand[name].renew(0)
        await source.stopped.wait()
        source.published.clear()
        source.frames = [edit(26)]
        cursor = await log.head(name)
        await source.published.wait()
        resumed = await log.read(name, cursor, count=1)
        assert [event.data["sequence"] for _, event in resumed.entries] == [
            "26"
        ]
    assert source.methods == ["SubscribeMessageEvents"] * 2
    assert source.closed == 2


@pytest.mark.parametrize(
    ("domain", "method"),
    [
        ("group", "SubscribeGroupEvents"),
        ("chat", "SubscribeChatEvents"),
        ("poll", "SubscribePollEvents"),
    ],
)
async def test_live_reads_page_through_only_the_requested_feed(
    tmp_path: Path, domain: str, method: str
) -> None:
    source = Broadcast(tmp_path)
    name = f"{domain}.live"
    change = {"chatGuid": "a", "occurredAt": NOW.isoformat()}
    source.frames = [
        {"sequence": sequence, f"{domain}Changed": change}
        for sequence in ("1", "2")
    ]
    async with asyncio.timeout(5), source.events.lifespan():
        cursor = await source.log.head(name)
        await source.published.wait()
        assert source.methods == [method]
        for expected in ("1", "2"):
            page = await source.log.read(name, cursor, count=1)
            sequences = [event.data["sequence"] for _, event in page.entries]
            assert sequences == [expected]
            assert not page.truncated and page.more == (expected == "1")
            cursor = page.cursor


def location(address: str, **fields: object) -> Object:
    return {
        "locationUpdated": {
            "sourceSequence": "1",
            "location": {"address": address, **fields},
        }
    }


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        ({"locationUpdated": {}}, -32603),
        (location("a", locationTimestamp="invalid"), -32603),
        (location("a", locationTimestamp=42), -32603),
        (AccessDeniedError(), -32024),
    ],
)
async def test_live_failure_is_reported_until_a_successful_restart(
    tmp_path: Path, failure: Object | PhotonError, code: int
) -> None:
    source = Broadcast(tmp_path)
    name = "location.updated"
    method = "WatchSharedFriendLocations"
    listener = source.events.listeners[method]
    feed = EventFeed(source.log, method, None)
    source.release.set()
    source.frames = [failure]
    async with asyncio.timeout(5):
        cursor = await source.log.head(name)
        with pytest.raises(PhotonError):
            await listener(feed)
        assert not await source.log.wait(name, cursor, timeout=0)
        assert not await source.log.wait(name, "stale-cursor", timeout=0)
        with pytest.raises(MCPError) as raised:
            await source.log.read(name, cursor, count=2)
        assert raised.value.code == code
        source.frames = [
            location("alice", locationTimestamp=NOW.isoformat()),
            location("bob", longAddress="😀" * 1000),
        ]
        await listener(feed)
        assert await source.log.wait(name, cursor, timeout=0)
        result = await source.log.read(name, cursor, count=2)
    (_, first), (_, second) = result.entries
    assert first.timestamp == NOW
    assert first.event_id != second.event_id
    assert (
        first.data["source_sequence"] == second.data["source_sequence"] == "1"
    )
    assert first.data["location"] == {
        "address": "alice",
        "locationTimestamp": NOW.isoformat(),
    }
    assert second.data["omitted"]
    assert second.data["location"] == {"address": "bob"}
    omitted = Location.model_validate(second.data)
    assert omitted.for_subscription() == omitted
    assert omitted.for_subscription(address="alice") is None
    assert omitted.for_subscription(address="bob") == omitted
    assert source.closed == 2


async def test_unverifiable_pairing_refuses_live_reads(tmp_path: Path) -> None:
    pair = Advanced(
        "test.invalid", None, SecretStr("test"), token_file=tmp_path / "gone"
    )
    log = LiveLog(Connection(Settings(pair, tmp_path)))
    with pytest.raises(MCPError) as raised:
        await log.head("poll.live")
    assert raised.value.code == -32024


def test_explicit_empty_address_is_not_a_wildcard() -> None:
    location = Location(source_sequence="1", location={"address": "alice"})
    assert location.for_subscription(address="") is None
