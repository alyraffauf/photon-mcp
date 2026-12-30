"""Public calls and field presence, checked at the other end of TLS."""

from uuid import UUID

import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError
from jsonschema import Draft202012Validator
from photon_service import CHAT, PHONE, SERVICE, Photon, services

from photon_mcp.protocol import METHODS, Object
from photon_mcp.schema import parameters
from photon_mcp.server import create_server

_ADDRESS = {"address": PHONE}
_CHAT = {"chatGuid": CHAT}
_PEOPLE = {**_CHAT, "addresses": ["bob@example.org", PHONE]}
_FILE = {"attachmentGuid": "file", "attachmentName": "demo.png"}
_MESSAGE = {"messageGuid": "old"}
_TARGET = {**_CHAT, **_MESSAGE, "targetPartIndex": 0}
_POLL = {"pollMessageGuid": "question"}
_CARD = {
    "teamId": "1234567890",
    "extensionBundleId": "net.example.game",
    "appName": "Chess",
    "url": "https://example.org/move",
    "layout": {"caption": "Your turn", "image": "+/8="},
    "appStoreId": "9007199254740993",
    "live": False,
}

# These are user-facing names and examples, independent of schema generation.
_EXAMPLES: dict[str, Object] = {
    "get_address_info": _ADDRESS,
    "get_focus_status": _ADDRESS,
    "get_imessage_availability": _ADDRESS,
    "get_attachment_info": {"attachmentGuid": "file"},
    "upload_attachment": {"fileName": "demo.png", "data": "Wg=="},
    "create_chat": {
        "addresses": [PHONE],
        "service": SERVICE,
        "initialMessage": {"text": "Hi", "attributedBody": "AA=="},
    },
    "get_chat": _CHAT,
    "get_chat_count": {"includeArchived": True},
    "mark_chat_read": _CHAT,
    "set_typing": {**_CHAT, "isTyping": True},
    "share_contact_info": _CHAT,
    "has_background": _CHAT,
    "set_background": {**_CHAT, "data": "AQI="},
    "set_preset_background": {**_CHAT, "preset": "BACKGROUND_PRESET_SKY_DUSK"},
    "remove_background": _CHAT,
    "set_display_name": {**_CHAT, "displayName": "Everyone"},
    "add_participants": _PEOPLE,
    "remove_participants": _PEOPLE,
    "leave_group": _CHAT,
    "get_icon": _CHAT,
    "set_icon": {**_CHAT, "data": "AQI="},
    "remove_icon": _CHAT,
    "list_shared_friend_locations": {},
    "get_shared_friend_location": _ADDRESS,
    "request_friend_location_sharing": {**_CHAT, **_ADDRESS},
    "get_message": _MESSAGE,
    "list_recent_messages": {"pageSize": 1, "pageToken": "1", "isRead": False},
    "list_chat_messages": {**_CHAT, "before": "2025-12-31T00:00:00Z"},
    "get_embedded_media": {**_CHAT, **_MESSAGE},
    "send_text_message": {
        **_CHAT,
        "text": "one two",
        "formatting": [{"type": "italic", "start": 4, "length": 3}],
        "enableLinkPreview": False,
        "clientMessageId": "same-on-retry",
    },
    "send_attachment_message": {
        **_CHAT,
        "attachment": _FILE,
        "replyTo": _MESSAGE,
    },
    "send_multipart_message": {
        **_CHAT,
        "parts": [{"text": "one"}, {"attachment": _FILE}],
    },
    "send_customized_mini_app_message": {**_CHAT, **_CARD},
    "update_customized_mini_app_message": {
        **_CARD,
        "session": {
            **_CHAT,
            **_MESSAGE,
            "sessionId": "game",
            "targetMessageGuid": "reply",
        },
    },
    "edit_message": {"target": _TARGET, "newText": "Corrected"},
    "unsend_message": {"target": _TARGET},
    "set_reaction": {
        "target": _TARGET,
        "reaction": {"kind": "MESSAGE_REACTION_KIND_LIKE"},
        "isSet": True,
    },
    "place_sticker": {
        "target": _TARGET,
        "sticker": _FILE,
        "placement": {"x": 0.5, "y": 0.75},
    },
    "notify_silenced_message": {**_CHAT, **_MESSAGE},
    "create_poll": {**_CHAT, "title": "Day?", "options": ["Sat", "Sun"]},
    "vote_poll": {**_POLL, "optionIdentifier": "sat"},
    "unvote_poll": _POLL,
    "add_poll_option": {**_POLL, "optionText": "Mon"},
    "get_poll": _POLL,
}


async def test_every_account_request_reaches_its_rpc_with_the_given_fields(
    photon: Photon,
) -> None:
    pending = {
        method.name: method.input_type
        for service in services()
        for method in service.methods
        if not method.server_streaming
    }
    issued: set[UUID] = set()
    async with Client(create_server(photon.settings, account=True)) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}
        for suffix, example in _EXAMPLES.items():
            tool = tools["api_" + suffix]
            Draft202012Validator.check_schema(tool.input_schema)
            result = await client.call_tool(tool.name, example)
            assert not result.is_error
            ((method, fields),) = photon.calls
            photon.calls.clear()
            expected = (
                suffix.title().replace("_", "").replace("Imessage", "IMessage")
            )
            assert method == expected
            descriptor = pending.pop(method)
            if (
                "client_message_id" in descriptor.fields_by_name
                and "clientMessageId" not in example
            ):
                identifier = UUID(str(fields.pop("clientMessageId")))
                assert identifier not in issued
                issued.add(identifier)
            assert fields == example
    assert not pending


async def test_rejected_writes_cannot_dispatch_a_partial_request(
    photon: Photon,
) -> None:
    invalid_parts = [
        {},
        {"text": "a", "attachment": _FILE},
        {"attachment": {"attachmentPath": "/some/path"}},
        {"attachment": {"attachmentName": "not-a-guid"}},
        {"text": 1},
        {"text": "hello", "bubbleIndex": True},
        {"text": "hello", "bubbleIndex": 1 << 31},
    ]
    partial = [[{"text": "first"}, bad] for bad in invalid_parts]
    async with Client(create_server(photon.settings, account=True)) as client:
        for parts in [[], *partial]:
            with pytest.raises(ToolError):
                await client.call_tool(
                    "api_send_multipart_message",
                    {**_CHAT, "parts": parts},
                )
    assert not photon.calls


def test_replay_counters_cannot_be_advertised_as_lossy_json_numbers() -> None:
    request = METHODS["CatchUpEvents"].input_type
    with pytest.raises(ValueError, match="after_sequence"):
        parameters(request)


async def test_app_store_id_requires_a_decimal_string(photon: Photon) -> None:
    async with Client(create_server(photon.settings, account=True)) as client:
        with pytest.raises(ToolError):
            await client.call_tool(
                "api_send_customized_mini_app_message",
                {**_CHAT, **_CARD, "appStoreId": "1\n"},
            )
    assert not photon.calls
