"""Verify mode boundaries and compare the live and durable MCP interfaces."""

import asyncio
import base64
import io
from itertools import product

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from fastmcp_events import EventsClientExtension, list_events, poll_events_mcp
from mcp_types import ImageContent
from photon_service import CHAT, PHONE, SERVICE, Photon
from PIL import Image

from photon_mcp.config import Settings
from photon_mcp.protocol import Object
from photon_mcp.server import create_server

_PAIRED = {
    "reply",
    "send",
    "send_attachment",
    "react",
    "photo",
    "set_typing",
    "mark_read",
    "status",
}
_LIVE = {
    "message.live": "SubscribeMessageEvents",
    "chat.live": "SubscribeChatEvents",
    "group.live": "SubscribeGroupEvents",
    "poll.live": "SubscribePollEvents",
    "location.updated": "WatchSharedFriendLocations",
}
_TIME = "2026-11-01T06:30:00Z"
_CONTEXT = {"occurredAt": _TIME, "chatGuid": CHAT}


async def test_access_modes_only_advertise_authorized_tools_and_events(
    photon: Photon,
) -> None:
    for paired, account in product([True, False], repeat=2):
        env = photon.env.copy()
        if not paired:
            env.pop("PHOTON_RECIPIENT")
        settings = Settings.load(env, account=True)
        if not paired and not account:
            with pytest.raises(ValueError, match="recipient"):
                create_server(settings)
            continue
        async with Client(
            create_server(settings, account=account),
            extensions=[EventsClientExtension()],
        ) as client:
            names = {tool.name for tool in await client.list_tools()}
            catalog = await list_events(client)
        wide = {name for name in names if name.startswith("api_")}
        assert len(wide) == (45 if account else 0)
        assert names - wide == (_PAIRED if paired else set())
        expected = {*_LIVE, "imessage.changed"} if account else set()
        if paired:
            expected.add("message.received")
        assert {event.name for event in catalog} == expected
        assert all(
            set(event.delivery) == {"push", "poll"} for event in catalog
        )
    assert not photon.calls


async def test_typing_rejects_non_booleans_before_writing(
    photon: Photon,
) -> None:
    async with Client(create_server(photon.settings)) as client:
        for invalid in ("false", 0, 1):
            with pytest.raises(ToolError):
                await client.call_tool("set_typing", {"active": invalid})
    assert not photon.calls


async def test_shutdown_releases_the_chat_and_partial_download(
    photon: Photon,
) -> None:
    attachment = {"guid": "file", "totalBytes": "2"}
    photon.streams["DownloadAttachment"] = [
        {"header": {"attachment": attachment}},
        {"primaryChunk": "QUI="},
    ]
    server = create_server(photon.settings, account=True)
    for offset, expected in enumerate((b"A", b"B")):
        async with Client(server) as client:
            await client.call_tool("status")
            result = await client.call_tool(
                "api_download_attachment",
                {"attachment_guid": "file", "offset": offset, "limit": 1},
            )
            page = result.structured_content
            assert page and base64.b64decode(page["data"]) == expected
    methods = [method for method, _ in photon.calls]
    assert methods.count("CreateChat") == 2
    assert methods.count("DownloadAttachment") == 2


async def test_live_subscriptions_agree_with_replay_and_close_their_streams(
    photon: Photon,
) -> None:
    changes: list[Object] = [
        {
            "messageChanged": {
                **_CONTEXT,
                "messageEdited": {"messageGuid": "a"},
            }
        },
        {"chatChanged": {**_CONTEXT, "markedRead": {}}},
        {"groupChanged": {**_CONTEXT, "iconChanged": {}}},
        {"pollChanged": {**_CONTEXT, "pollMessageGuid": "b", "voted": {}}},
    ]
    location: Object = {
        "locationUpdated": {
            "sourceSequence": "9",
            "location": {
                "address": PHONE,
                "latitude": 18.5,
                "locationTimestamp": _TIME,
            },
        }
    }
    async with (
        asyncio.timeout(10),
        Client(
            create_server(photon.settings, account=True),
            extensions=[EventsClientExtension()],
        ) as client,
    ):
        initial = await poll_events_mcp(client, "imessage.changed")
        for sequence, change in enumerate(changes, start=1):
            photon.history.append({"sequence": str(sequence), **change})
        replay = await poll_events_mcp(
            client, "imessage.changed", cursor=initial.cursor
        )
        assert [event.data["sequence"] for event in replay.events] == [
            "1",
            "2",
            "3",
            "4",
        ]
        for name, frame in zip(
            _LIVE, [*photon.history, location], strict=True
        ):
            photon.streams[_LIVE[name]] = [{"heartbeat": {}}, frame]
            head = await poll_events_mcp(client, name)
            assert not head.events
            while True:
                batch = await poll_events_mcp(client, name, cursor=head.cursor)
                if batch.events:
                    break
            (live,) = batch.events
            if name == "location.updated":
                assert live.data["source_sequence"] == "9"
                assert live.data["location"]["latitude"] == pytest.approx(18.5)
                continue
            durable = replay.events[int(str(frame["sequence"])) - 1]
            assert live.data["domain"] == name.removesuffix(".live")
            assert live.event_id == durable.event_id
            assert live.timestamp == durable.timestamp
            assert live.data == durable.data
    outstanding = {"CatchUpEvents", *_LIVE.values()}
    async with asyncio.timeout(5):
        while outstanding:
            outstanding.discard(await photon.closed.get())


def _incoming(guid: str, file: Object) -> Object:
    message = {
        "guid": guid,
        "sender": {"address": PHONE, "service": SERVICE},
        "chatGuids": [CHAT],
        "content": {"text": "Look", "attachments": [file]},
    }
    return {
        "sequence": "1",
        "messageChanged": {
            **_CONTEXT,
            "messageReceived": {"message": message},
        },
    }


async def test_paired_photo_and_account_pages_share_only_the_still(
    photon: Photon,
) -> None:
    buffer = io.BytesIO()
    Image.new("RGB", (12, 7), "green").save(buffer, "PNG")
    still = buffer.getvalue()
    attachment: Object = {
        "guid": "picture",
        "totalBytes": str(len(still)),
        "transferState": "TRANSFER_STATE_FINISHED",
        "mimeType": "image/png",
    }
    photon.responses["GetAttachmentInfo"] = {"attachment": attachment}
    photon.streams["DownloadAttachment"] = [
        {
            "header": {
                "attachment": attachment,
                "companion": {"totalBytes": "3"},
            }
        },
        {"primaryChunk": base64.urlsafe_b64encode(still).decode()},
        {"companionChunk": "QUJD"},
    ]
    async with Client(
        create_server(photon.settings, account=True),
        extensions=[EventsClientExtension()],
    ) as client:
        initial = await poll_events_mcp(client, "message.received")
        photon.history.append(_incoming("msg", attachment))
        batch = await poll_events_mcp(
            client, "message.received", cursor=initial.cursor
        )
        (incoming,) = batch.events
        request = {"attachment_guid": incoming.data["attachments"][0]["guid"]}
        with pytest.raises(ToolError):
            await client.call_tool(
                "photo", {**request, "message_ref": "different"}
            )
        result = await client.call_tool(
            "photo", {**request, "message_ref": incoming.data["message_ref"]}
        )
        (image,) = result.content
        assert isinstance(image, ImageContent)
        with Image.open(io.BytesIO(base64.b64decode(image.data))) as picture:
            assert picture.format == "JPEG"
            assert picture.size == (12, 7)

        for component, source in [("primary", still), ("companion", b"ABC")]:
            result = await client.call_tool(
                "api_download_attachment", {**request, "component": component}
            )
            page = result.structured_content
            assert page and page["next_offset"] is None
            assert base64.b64decode(page["data"]) == source
