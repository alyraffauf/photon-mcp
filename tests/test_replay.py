import json
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from event_source import NOW, History
from fastmcp_events import EventPoll
from hypothesis import given, strategies as st
lazy from mcp import MCPError

from photon_mcp.errors import (
    AccessDeniedError,
    CursorExpiredError,
    PhotonError,
)
from photon_mcp.protocol import Object
from photon_mcp.replay import Cursor, sequence_number


async def test_max_age_includes_only_the_boundary_and_newer(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    source.now = NOW + timedelta(milliseconds=1, microseconds=1)
    account = source.readers.account
    start = await account(EventPoll())
    source.load(
        {
            "sequence": "1",
            "chatChanged": {
                "chatGuid": "a",
                "occurredAt": "2026-12-29T00:00:00.000000Z",
            },
        },
        {
            "sequence": "2",
            "chatChanged": {
                "chatGuid": "a",
                "occurredAt": "2026-12-29T00:00:00.000001Z",
            },
        },
    )
    page = await account(EventPoll(cursor=start.cursor, max_age_ms=1))
    assert [event.data["sequence"] for event in page.events] == ["2"]
    assert page.truncated
    assert not (await account(EventPoll(cursor=page.cursor))).events


async def test_age_cutoff_follows_the_backlog_but_not_future_polls(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    poll = source.readers.account
    start = await poll(EventPoll())
    old = (NOW - timedelta(seconds=1)).isoformat()
    source.load(change(1, isFromMe=True, occurredAt=old))
    hidden = await poll(EventPoll(cursor=start.cursor, max_age_ms=1))
    assert not hidden.events and not hidden.truncated
    source.load(change(2), change(3), change(4, occurredAt=old))
    first = await poll(
        EventPoll(cursor=hidden.cursor, max_age_ms=1, max_events=1)
    )
    assert first.has_more and not first.truncated
    source.now += timedelta(seconds=2)
    last = await poll(EventPoll(cursor=first.cursor))
    assert last.truncated and not last.has_more
    assert [e.data["sequence"] for e in last.events] == ["3"]
    source.load(change(5, occurredAt=old))
    live = await poll(EventPoll(cursor=last.cursor))
    assert [e.data["sequence"] for e in live.events] == ["5"]


def change(sequence: int, domain: str = "chat", **fields: object) -> Object:
    return {
        "sequence": str(sequence),
        f"{domain}Changed": {
            "chatGuid": "a",
            "occurredAt": NOW.isoformat(),
            **fields,
        },
    }


DOMAINS = ("chat", "group", "message", "poll")
records = st.tuples(
    st.sampled_from(DOMAINS), st.sampled_from(["a", "b"]), st.booleans()
)


@given(
    additions=st.lists(st.lists(records, max_size=8), min_size=3, max_size=8),
    arguments=st.fixed_dictionaries(
        {},
        optional={
            "domain": st.sampled_from(DOMAINS),
            "chat_guid": st.just("a"),
            "poll_message_guid": st.just("vote"),
            "include_self": st.booleans(),
        },
    ),
    limit=st.integers(1, 5),
)
async def test_replay_tracks_only_the_unread_matching_suffix(
    additions: list[list[tuple[str, str, bool]]],
    arguments: Object,
    limit: int,
) -> None:
    with TemporaryDirectory() as directory:
        source = History(Path(directory))
        account = source.readers.account
        history = [change(1)]
        source.load(*history)
        page = await account(EventPoll(arguments=arguments))
        assert not page.events and not page.truncated
        unread: list[str] = []
        for records in additions:
            for domain, chat, own in records:
                sequence = len(history) * 3
                fields: Object = {"chatGuid": chat, "isFromMe": own}
                if domain == "poll":
                    fields["pollMessageGuid"] = "vote"
                history.append(change(sequence, domain, **fields))
                if (
                    (not own or arguments.get("include_self"))
                    and arguments.get("chat_guid", chat) == chat
                    and arguments.get("domain", domain) == domain
                    and arguments.get("poll_message_guid")
                    in (None, fields.get("pollMessageGuid"))
                ):
                    unread.append(str(sequence))
            source.load(*history)
            request = EventPoll(
                arguments=arguments, cursor=page.cursor, max_events=limit
            )
            page = await account(request)
            assert [event.data["sequence"] for event in page.events] == unread[
                :limit
            ]
            del unread[:limit]
            assert page.has_more == bool(unread)
            assert not page.truncated
        assert source.closed == len(source.requests)


async def test_filters_scope_the_cursor_and_an_empty_page_commits_head(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    account = source.readers.account
    start = await account(EventPoll())
    source.load(change(4))
    arguments = {"domain": "message", "chat_guid": "a"}
    reset = await account(EventPoll(arguments, start.cursor))
    assert reset.truncated and not reset.events

    source.load(change(5, "group"))
    empty = await account(EventPoll(arguments, reset.cursor))
    assert not empty.truncated and not empty.events
    source.load(change(7, "message", messageEdited={"messageGuid": "m"}))
    reversed_args = dict(reversed(list(arguments.items())))
    page = await account(EventPoll(reversed_args, empty.cursor))
    assert source.requests[-1] == {"afterSequence": "5"}
    assert not page.truncated
    assert [event.data["message_guid"] for event in page.events] == ["m"]


async def test_replay_limits_count_and_preserves_a_stable_retry(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    account = source.readers.account
    start = await account(EventPoll())
    source.load(*(change(i) for i in range(1, 52)))
    request = EventPoll(cursor=start.cursor, max_events=51)
    page = await account(request)
    assert [event.data["sequence"] for event in page.events] == [
        str(i) for i in range(1, 51)
    ]
    assert len({event.event_id for event in page.events}) == 50
    assert page.has_more
    assert source.closed == 2
    assert await account(request) == page
    tail = await account(EventPoll(cursor=page.cursor))
    assert [event.data["sequence"] for event in tail.events] == ["51"]
    assert not tail.has_more


async def test_replay_cuts_before_escaped_payloads_overflow(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    start = await source.readers.account(EventPoll())
    fields = {"messageGuid": "a", "content": {"text": "😀" * 10_000}}
    first = change(1, "message", messageEdited=fields)
    second = change(2, "message", messageEdited=fields)
    large = change(
        3, "poll", pollMessageGuid="vote", created={"title": "x" * (160 << 10)}
    )
    incoming = change(
        4,
        "message",
        messageReceived={
            "message": {"guid": "b", "content": {"text": "x" * (160 << 10)}}
        },
    )
    source.load(first, second, large, incoming)
    page = await source.readers.account(EventPoll(cursor=start.cursor))
    assert page.has_more
    assert [event.data["change"] for event in page.events] == [
        first["messageChanged"]
    ]
    tail = await source.readers.account(EventPoll(cursor=page.cursor))
    assert not tail.has_more
    ordinary, omitted, received = tail.events
    assert ordinary.data["change"] == second["messageChanged"]
    assert not ordinary.data["omitted"]
    assert received.data["omitted"] and not received.data["change"]
    assert received.data["message_guid"] == "b"
    assert omitted.data == {
        "sequence": "3",
        "domain": "poll",
        "chat_guid": "a",
        "is_from_me": False,
        "poll_message_guid": "vote",
        "message_guid": None,
        "omitted": True,
        "change": {},
    }
    for batch in (page, tail):
        assert len(json.dumps([e.data for e in batch.events])) <= 220 << 10


async def test_reset_resumes_from_new_head_without_leaking_history(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    account = source.readers.account
    arguments = {"domain": "chat"}
    initial = await account(EventPoll(arguments))
    source.load(change(2, chatGuid="before"), change(8))
    old = await account(EventPoll(arguments, initial.cursor))
    source.load(change(1))
    reset = await account(EventPoll(arguments, old.cursor))
    assert reset.truncated and not reset.events
    source.load(change(2), change(3, "group"))
    page = await account(EventPoll(arguments, reset.cursor, max_age_ms=10**20))
    assert not page.truncated
    assert [event.data["sequence"] for event in page.events] == ["2"]
    assert old.events[0].event_id != page.events[0].event_id
    retry = await account(EventPoll(arguments, reset.cursor))
    assert retry.events == page.events


@pytest.mark.parametrize(
    ("failure", "code"),
    [
        ([AccessDeniedError()], -32024),
        ([CursorExpiredError()], -32603),
        ([PhotonError()], -32603),
        ([], -32603),
        ([change(2), change(2)], -32603),
        ([change(2), {"complete": {"headSequence": "1"}}], -32603),
        ([{"sequence": "1"}], -32603),
        ([{"sequence": "1", "chatChanged": {"chatGuid": "a"}}], -32603),
        ([change(1, occurredAt="invalid")], -32603),
        ([change(1, chatGuid="a" * (220 << 10))], -32603),
    ],
)
async def test_replay_failure_closes_stream_and_permits_retry(
    tmp_path: Path, failure: list[Object | PhotonError], code: int
) -> None:
    source = History(tmp_path)
    account = source.readers.account
    start = await account(EventPoll())
    source.frames = failure
    request = EventPoll(cursor=start.cursor)
    with pytest.raises(MCPError) as raised:
        await account(request)
    assert raised.value.code == code
    assert source.closed == len(source.requests)
    source.load(change(1))
    source.frames.insert(0, {"heartbeat": {}})
    assert [
        event.data["sequence"] for event in (await account(request)).events
    ] == ["1"]


@pytest.mark.parametrize(
    "raw", ["", "-1", "+1", "0\n", "１２", str(1 << 64), "0" * 21, 1, True]
)
def test_invalid_sequence_cannot_advance_replay(raw: object) -> None:
    with pytest.raises(PhotonError):
        sequence_number(raw)


@given(st.integers(min_value=0, max_value=(1 << 64) - 1))
def test_sequence_retains_all_64_bits(value: int) -> None:
    assert sequence_number(str(value)) == value


@pytest.mark.parametrize(
    "raw", ["garbage", "v1.chat.-1.", "v1.chat.1.bad", "v1.chat.1.1"]
)
def test_unusable_checkpoint_never_resumes_at_untrusted_offset(
    raw: str,
) -> None:
    assert Cursor.parse("chat", raw) == Cursor("chat")
