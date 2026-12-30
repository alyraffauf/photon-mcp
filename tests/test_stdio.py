"""One conversation using the stateless MCP Events messages sent by Albedo."""

import asyncio
import json
import sys
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from photon_service import CHAT, PHONE, SERVICE, Photon

import photon_mcp
from photon_mcp.ambient import environment, utc_now
from photon_mcp.protocol import Object

_PREFIX = "io.modelcontextprotocol/"
_META = {
    _PREFIX + "protocolVersion": "2026-07-28",
    _PREFIX + "clientInfo": {"name": "harness", "version": "1"},
    _PREFIX + "clientCapabilities": {"extensions": {_PREFIX + "events": {}}},
}
_NAME = "message.received"


class Harness:
    def __init__(self, process: asyncio.subprocess.Process) -> None:
        assert process.stdin is not None and process.stdout is not None
        self.send = process.stdin
        self.receive = process.stdout

    def request(
        self, number: int | None, method: str, **params: object
    ) -> None:
        fields: Object = {
            "jsonrpc": "2.0",
            "method": method,
            "params": {"_meta": _META, **params},
        }
        if number is not None:
            fields["id"] = number
        self.send.write(json.dumps(fields).encode() + b"\n")

    async def read(self) -> dict[str, Any]:
        packet = json.loads(await self.receive.readline())
        assert packet["jsonrpc"] == "2.0" and "error" not in packet
        return packet

    async def call(
        self, number: int, method: str, **params: object
    ) -> dict[str, Any]:
        self.request(number, method, **params)
        packet = await self.read()
        assert packet["id"] == number
        return packet["result"]


async def _exchange(client: Harness, photon: Photon) -> None:
    discovery = await client.call(1, "server/discover")
    assert _PREFIX + "events" in discovery["capabilities"]["extensions"]
    status = await client.call(2, "tools/call", name="status", arguments={})
    assert status["structuredContent"]["chat_guid"] == CHAT
    start = await client.call(3, "events/poll", name=_NAME)
    assert start["events"] == []
    assert start["nextPollMs"] == 2000
    for sequence, item in [(100, {"itemType": 999}), (101, {})]:
        message = {
            "guid": f"msg{sequence}",
            "sender": {"address": PHONE, "service": SERVICE},
            "content": {"text": "Hello"},
            **item,
        }
        photon.history.append(
            {
                "sequence": str(sequence),
                "messageChanged": {
                    "chatGuid": CHAT,
                    "occurredAt": "2026-08-01T18:00:00Z",
                    "messageReceived": {"message": message},
                },
            }
        )
    client.request(4, "events/stream", name=_NAME, cursor=start["cursor"])
    active = await client.read()
    assert active["method"] == "notifications/events/active"
    notice = await client.read()
    assert notice["method"] == "notifications/events/event"
    event = notice["params"]
    assert event["_meta"][_PREFIX + "subscriptionId"] == 4
    assert event["data"]["message_ref"] == "msg101"
    # Cancel a running RPC, while the stdio session stays open.
    while not photon.closed.empty():
        photon.closed.get_nowait()
    entered, release = asyncio.Event(), asyncio.Event()
    photon.pause["CatchUpEvents"] = (entered, release)
    await entered.wait()
    client.request(None, "notifications/cancelled", requestId=4)
    assert await photon.closed.get() == "CatchUpEvents"
    release.set()
    resumed = await client.call(
        5, "events/poll", name=_NAME, cursor=event["cursor"]
    )
    assert resumed["events"] == [] and not resumed["truncated"]

    photon.responses["SendTextMessage"] = {"message": {"guid": "receipt"}}
    for number, (tool, arguments) in enumerate(
        [
            ("mark_read", {}),
            ("set_typing", {"active": True}),
            (
                "reply",
                {"message_ref": "msg101", "text": "Hello!", "thread": True},
            ),
        ],
        start=6,
    ):
        result = await client.call(
            number, "tools/call", name=tool, arguments=arguments
        )
        assert not result["isError"]
    writes = [
        (method, fields)
        for method, fields in photon.calls
        if method not in {"CreateChat", "CatchUpEvents"}
    ]
    assert [method for method, _ in writes] == [
        "MarkChatRead",
        "SetTyping",
        "SendTextMessage",
        "SetTyping",
    ]
    assert all(fields["chatGuid"] == CHAT for _, fields in writes)
    assert writes[1][1]["isTyping"] is True
    assert writes[2][1]["replyTo"] == {"messageGuid": "msg101"}
    assert writes[3][1].get("isTyping", False) is False


@asynccontextmanager
async def _stdio(photon: Photon, *args: str) -> AsyncGenerator[Harness]:
    forwarded = {
        "PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION",
        "PYTHONDONTWRITEBYTECODE",
    }
    env = {
        **photon.env,
        "PYTHONPATH": str(Path(photon_mcp.__file__).parents[1]),
        "PYTHONOPTIMIZE": str(sys.flags.optimize),
        **{
            key: value
            for key, value in environment().items()
            if key in forwarded or key.startswith("COVERAGE_")
        },
    }
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "photon_mcp",
        *args,
        env=env,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
    )
    client = Harness(process)
    try:
        async with asyncio.timeout(15):
            yield client
    finally:
        client.send.close()
        try:
            async with asyncio.timeout(5):
                await process.wait()
        except TimeoutError:
            process.kill()
            await process.wait()
            raise
    assert process.returncode == 0


async def test_stdio_stream_cancel_resume_and_reply(photon: Photon) -> None:
    async with _stdio(photon) as client:
        catalog = await client.call(0, "tools/list")
        assert all(
            not tool["name"].startswith("api_") for tool in catalog["tools"]
        )
        await _exchange(client, photon)


async def test_stream_max_age_applies_to_every_backlog_page(
    photon: Photon,
) -> None:
    name = "imessage.changed"
    async with _stdio(photon, "--account") as client:
        start = await client.call(1, "events/poll", name=name)
        now = utc_now().isoformat()
        for number in range(1, 54):
            photon.history.append(
                {
                    "sequence": str(number),
                    "chatChanged": {
                        "chatGuid": CHAT,
                        "occurredAt": "2000-01-01T00:00:00Z"
                        if number == 52
                        else now,
                    },
                }
            )
        client.request(
            2,
            "events/stream",
            name=name,
            cursor=start["cursor"],
            maxAgeMs=60_000,
        )
        assert (await client.read())["method"] == "notifications/events/active"
        sequences = []
        for _ in range(50):
            event = await client.read()
            sequences.append(event["params"]["data"]["sequence"])
        assert sequences == [str(i) for i in range(1, 51)]
        gap = await client.read()
        assert gap["method"] == "notifications/events/active"
        assert gap["params"]["truncated"]
        for expected in ("51", "53"):
            assert (await client.read())["params"]["data"][
                "sequence"
            ] == expected
        client.request(None, "notifications/cancelled", requestId=2)


async def test_account_cli_distinguishes_queries_from_writes(
    photon: Photon,
) -> None:
    async with _stdio(photon, "--account") as client:
        catalog = await client.call(1, "tools/list")
        tools = {tool["name"]: tool for tool in catalog["tools"]}
        assert tools["status"]["annotations"].get("readOnlyHint") is not True
        assert "api_mark_chat_read" in tools and "api_get_chat" in tools
        assert tools["api_get_chat"]["annotations"]["readOnlyHint"] is True
        mark_read = tools["api_mark_chat_read"]
        assert mark_read["annotations"]["readOnlyHint"] is False
        assert not photon.calls

        photon.responses["ListRecentMessages"] = {
            "messages": [{"guid": "first", "content": {"text": "hello"}}],
            "nextPageToken": "second-page",
        }
        query = "api_list_recent_messages"
        first = await client.call(
            2, "tools/call", name=query, arguments={"pageSize": 1}
        )
        page = first["structuredContent"]
        assert page["messages"][0]["content"]["text"] == "hello"
        photon.responses["ListRecentMessages"] = {
            "messages": [{"guid": "second"}]
        }
        second = await client.call(
            3,
            "tools/call",
            name=query,
            arguments={"pageToken": page["nextPageToken"]},
        )
        assert photon.calls[-1] == (
            "ListRecentMessages",
            {"pageToken": "second-page"},
        )
        assert second["structuredContent"]["messages"][0]["guid"] == "second"


async def test_cancelling_a_send_keeps_the_session_and_blocks_duplicates(
    photon: Photon,
) -> None:
    entered, release = asyncio.Event(), asyncio.Event()
    photon.pause["SendTextMessage"] = (entered, release)
    photon.responses["SendTextMessage"] = {"message": {"guid": "sent"}}
    args = {"text": "Hello", "key": "once"}
    async with _stdio(photon) as client:
        await client.call(1, "server/discover")
        client.request(2, "tools/call", name="send", arguments=args)
        await entered.wait()
        client.request(None, "notifications/cancelled", requestId=2)
        assert await photon.closed.get() == "SendTextMessage"
        release.set()
        retry = await client.call(3, "tools/call", name="send", arguments=args)
        assert retry["isError"]
    assert [name for name, _ in photon.calls].count("SendTextMessage") == 1
