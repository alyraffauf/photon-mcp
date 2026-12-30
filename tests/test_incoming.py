import json
from pathlib import Path

import pytest
from event_source import CHAT, NOW, SENDER, History
from fastmcp_events import EventPoll
from hypothesis import given, strategies as st
lazy from mcp import MCPError

from photon_mcp.connection import IMESSAGE
from photon_mcp.errors import PhotonError
from photon_mcp.incoming import Message, bounded_text
from photon_mcp.ledger import Intent
from photon_mcp.protocol import Object


def message(guid: str, text: str, **fields: object) -> Object:
    return {
        "guid": guid,
        "sender": {"service": IMESSAGE, "address": SENDER},
        "chatGuids": [CHAT],
        "dateCreated": NOW.isoformat(),
        "content": {"text": text},
        **fields,
    }


def received(sequence: int, payload: Object, **fields: object) -> Object:
    return {
        "sequence": str(sequence),
        "messageChanged": {
            "chatGuid": CHAT,
            "occurredAt": NOW.isoformat(),
            "messageReceived": {"message": payload},
            **fields,
        },
    }


async def test_invalid_references_never_shadow_replyable_messages(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    poll = source.readers.messages
    start = await poll(EventPoll())
    source.load(
        received(1, message("a" * 257, "invalid")),
        received(2, message("lost-1", "valid")),
        received(3, message("lost-lost-1", "also valid")),
        received(4, message("é" * 128, "256 bytes")),
        received(5, message("é" * 128 + "a", "257 bytes")),
        received(6, message("", "unnamed\ufffc")),
    )
    page = await poll(EventPoll(cursor=start.cursor))
    assert len({event.event_id for event in page.events}) == 6
    assert [event.data["message_ref"] for event in page.events] == [
        None,
        "lost-1",
        "lost-lost-1",
        "é" * 128,
        None,
        None,
    ]
    assert "unnamed" in page.events[-1].data["text"]
    with pytest.raises(PhotonError):
        source.ledger.lookup(Intent("reply", "", "hello"))
    assert (await poll(EventPoll(cursor=start.cursor))).events == page.events


async def test_failed_page_does_not_authorize_a_reply_until_retry(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    poll = source.readers.messages
    start = await poll(EventPoll())
    request = EventPoll(cursor=start.cursor)
    item = received(1, message("m", "hello"))
    reply = Intent("reply", "m", "ok")
    source.frames = [item, PhotonError()]
    with pytest.raises(MCPError) as raised:
        await poll(request)
    assert raised.value.code == -32603
    with pytest.raises(PhotonError):
        source.ledger.lookup(reply)

    source.load(item)
    page = await poll(request)
    assert [event.data["message_ref"] for event in page.events] == ["m"]
    assert source.ledger.lookup(reply) is None


def link(sequence: int = 1) -> Object:
    return received(
        sequence,
        message(
            "url",
            "",
            content={
                "text": "https://example.org",
                "balloonBundleId": "com.apple.messages.URLBalloonProvider",
            },
        ),
    )


@pytest.mark.parametrize(
    ("start", "end", "matches"),
    [
        ("00.000000001", "00", False),
        ("00", "00", True),
        ("00", "01", True),
        ("00", "01.000000001", False),
    ],
)
def test_caption_window_preserves_photon_nanoseconds(
    start: str, end: str, *, matches: bool
) -> None:
    preview = Message.model_validate(
        {"guid": "url", "dateCreated": f"2026-12-29T00:00:{start}Z"}
    )
    caption = Message.model_validate(
        {
            "guid": "caption",
            "dateCreated": f"2026-12-29T00:00:{end}Z",
            "replyToGuid": "url",
        }
    )
    assert caption.captions(preview) is matches


@pytest.mark.parametrize(
    "fields",
    [
        {"sender": None},
        {"sender": {"address": SENDER, "service": "CHAT_SERVICE_TYPE_SMS"}},
        {"sender": {"address": "bob@example.org", "service": IMESSAGE}},
        {"chatGuids": [CHAT, "other"]},
        {"sender": {"address": SENDER, "service": 999}},
        {"isSystemMessage": True},
        {"isServiceMessage": True},
        {"isFromMe": True},
        {"reaction": {}},
        {"itemType": 999},
    ],
)
def test_only_ordinary_messages_from_the_paired_sender_are_eligible(
    tmp_path: Path, fields: Object
) -> None:
    line = History(tmp_path).line
    incoming = message("id", "test") | fields
    change: Object = {
        "chatGuid": CHAT,
        "messageReceived": {"message": incoming},
    }
    assert Message.received(change, line) is None


async def test_old_unrelated_messages_do_not_signal_a_gap(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    start = await source.readers.messages(EventPoll())
    source.load(
        {
            "sequence": "1",
            "chatChanged": {"chatGuid": CHAT, "occurredAt": NOW.isoformat()},
        },
        received(
            2,
            message("id", "other"),
            chatGuid="other",
            occurredAt="2024-01-01T00:00:00Z",
        ),
        received(3, message("normal", "test")),
    )
    page = await source.readers.messages(
        EventPoll(cursor=start.cursor, max_age_ms=0)
    )
    assert not page.truncated
    assert [e.data["message_ref"] for e in page.events] == ["normal"]


async def test_pending_preview_survives_restart_until_caption(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    poll = source.readers.messages
    start = await poll(EventPoll())
    ignored = received(2, message("ignored", "other"), chatGuid="other")
    source.load(link(), ignored)
    held = await poll(EventPoll(cursor=start.cursor))
    assert not held.events and not held.has_more
    restarted = History(tmp_path)
    caption = message("caption", "Here", replyToGuid="url")
    restarted.load(link(), ignored, received(3, caption))
    page = await restarted.readers.messages(EventPoll(cursor=held.cursor))
    assert [item.data["message_ref"] for item in page.events] == ["caption"]
    event = page.events[0]
    assert event.data["text"] == "https://example.org\nHere"
    assert event.data["reply_to"] is None
    assert restarted.ledger.lookup(Intent("reply", "caption", "ok")) is None
    with pytest.raises(PhotonError):
        restarted.ledger.lookup(Intent("reply", "url", "ok"))


async def test_a_full_page_keeps_the_pending_preview_for_the_next_page(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    poll = source.readers.messages
    start = await poll(EventPoll())
    source.load(link(2))
    held = await poll(EventPoll(cursor=start.cursor))
    # A previously absent earlier change becomes visible on replay.
    source.load(received(1, message("first", "hello")), link(2))
    partial = await poll(EventPoll(cursor=held.cursor, max_events=1))
    assert [event.data["message_ref"] for event in partial.events] == ["first"]
    assert partial.has_more
    page = await poll(EventPoll(cursor=partial.cursor))
    assert [event.data["message_ref"] for event in page.events] == ["url"]
    assert not page.has_more


@pytest.mark.parametrize(
    "fields",
    [
        {"replyToGuid": "other"},
        {"replyToGuid": "url", "replyTargetGuid": "thread"},
        {"replyToGuid": "url", "dateCreated": None},
    ],
)
async def test_unrelated_replies_do_not_consume_a_preview_or_its_place(
    tmp_path: Path, fields: Object
) -> None:
    source = History(tmp_path)
    poll = source.readers.messages
    page = await poll(EventPoll())
    source.load(
        received(1, message("first", "hello")),
        link(2),
        received(3, message("last", "world", **fields)),
    )
    for expected in ("first", "url", "last"):
        page = await poll(EventPoll(cursor=page.cursor, max_events=1))
        assert [event.data["message_ref"] for event in page.events] == [
            expected
        ]
        assert page.has_more == (expected != "last")
    assert page.events[0].data["reply_to"] == fields.get("replyTargetGuid")


async def test_only_delivered_photo_handles_enter_the_ledger(
    tmp_path: Path,
) -> None:
    source = History(tmp_path)
    poll = source.readers.messages
    start = await poll(EventPoll())
    attachments = [
        {"guid": "hidden", "isHidden": True},
        {"guid": "sticker", "isSticker": True},
        {"guid": "outgoing", "isOutgoing": True},
        {"guid": "bad\0guid"},
        *[
            {"guid": str(i), "fileName": "me\0.jpg", "mimeType": "image/jpeg"}
            for i in range(9)
        ],
    ]
    incoming = message(
        "photo",
        "",
        content={"text": "ok\ufffc", "attachments": attachments},
        sender={"address": SENDER.upper(), "service": IMESSAGE},
    )
    source.load(
        received(1, message("old", "old"), occurredAt="2026-01-01T00:00:00Z"),
        received(2, message("empty", "  ")),
        received(3, message("self", "me"), isFromMe=True),
        received(4, incoming, chatGuid=CHAT.upper()),
        received(5, incoming | {"guid": "next"}),
    )
    page = await poll(
        EventPoll(cursor=start.cursor, max_events=1, max_age_ms=0)
    )
    assert page.has_more and page.truncated
    (item,) = page.events
    assert item.data["message_ref"] == "photo"
    assert item.data["text"].endswith("\nok")
    assert item.data["attachments"] == [
        {"guid": str(i), "file_name": "me.jpg", "mime_type": "image/jpeg"}
        for i in range(8)
    ]
    source.ledger.require_photo("photo", "7")
    for hidden in ("hidden", "sticker", "outgoing", "8", "bad\0guid"):
        with pytest.raises(PhotonError):
            source.ledger.require_photo("photo", hidden)
    with pytest.raises(PhotonError):
        source.ledger.require_photo("next", "0")
    await poll(EventPoll(cursor=page.cursor))
    source.ledger.require_photo("next", "0")


@pytest.mark.parametrize(
    "replacement",
    [
        {"guid": "other"},
        {"chatGuids": []},
        {"chatGuids": ["other"]},
        {"isFromMe": True},
        {"sender": None},
        PhotonError(),
        {},
    ],
)
async def test_hydration_requires_the_same_message_and_conversation(
    tmp_path: Path, replacement: Object | PhotonError
) -> None:
    source = History(tmp_path)
    placeholder = Message.model_validate(message("id", "old\ufffc"))
    stored = message(
        "id", "", content={"text": "new", "attachments": [{"guid": "file"}]}
    )
    source.stored["id"] = (
        replacement
        if isinstance(replacement, PhotonError)
        else {"message": stored | replacement}
    )
    payload = await placeholder.incoming(source.line)
    assert payload is not None
    if replacement == {}:
        assert payload.text == "new"
        assert [item.guid for item in payload.attachments] == ["file"]
    else:
        assert payload.text == "[An attachment was unavailable.]\nold"
        assert not payload.attachments


@given(st.text(max_size=1000))
def test_short_message_preserves_unicode_and_removes_nuls(text: str) -> None:
    assert bounded_text(text) == text.replace("\0", "\ufffd")


@pytest.mark.parametrize("character", ["😀", "\n", "'", "\x01"])
def test_long_text_retains_a_complete_prefix_and_truncation_notice(
    character: str,
) -> None:
    text = character * 100_000
    notice, prefix = bounded_text(text).split("\n", 1)
    assert notice == "[Message truncated.]"
    assert text.startswith(prefix)
    assert len(json.dumps(prefix)) <= 96 << 10
    assert len(json.dumps(prefix + character)) > 96 << 10
