"""Exercise paired writes against SQLite and scripted Photon replies."""

import asyncio
import threading
from collections.abc import AsyncGenerator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import override

import pytest
from pydantic import SecretStr
lazy import anyio

from photon_mcp.config import Advanced, Settings
from photon_mcp.connection import Connection, Route
from photon_mcp.errors import PhotonError, RefusedError, UncertainError
from photon_mcp.ledger import Intent, Ledger
from photon_mcp.outbox import Outbox
from photon_mcp.protocol import METHODS, Object, encode


@dataclass
class Photon:
    responses: list[Object | BaseException | asyncio.Future[Object]]
    requests: list[tuple[str, Object]] = field(default_factory=list)
    waiting: asyncio.Event = field(default_factory=asyncio.Event)

    async def connect(self, _settings: Settings) -> Route:
        if not self.responses:
            raise AssertionError("An offline retry must not connect")
        return Route(self, shared=True)

    async def unary(self, method: str, fields: Object) -> Object:
        encode(METHODS[method].input_type, fields)
        self.requests.append((method, fields))
        result = self.responses.pop(0)
        if isinstance(result, BaseException):
            raise result
        if isinstance(result, asyncio.Future):
            self.waiting.set()
            return await result
        return result

    def stream(self, method: str, fields: Object) -> AsyncGenerator[Object]:
        raise AssertionError(f"Unexpected stream {method} {fields}")

    async def close(self) -> None:
        pass

    def outbox(self, settings: Settings) -> Outbox:
        return Outbox(Connection(settings, self.connect), Ledger(settings))


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    pair = Advanced("example.org:443", "+15550101111", SecretStr("token"))
    return Settings(pair, tmp_path)


async def test_cancel_during_upload_permits_retry(settings: Settings) -> None:
    photon = Photon(
        [
            asyncio.get_running_loop().create_future(),
            {"attachment": {"guid": "upload"}},
            {"message": {"guid": "sent"}},
        ]
    )
    outbox = photon.outbox(settings)
    task = asyncio.create_task(outbox.send_attachment("a", "YQ==", key="k"))
    async with asyncio.timeout(5):
        await photon.waiting.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert await outbox.send_attachment("a", "YQ==", key="k") == "sent"
    assert [method for method, _ in photon.requests] == [
        "UploadAttachment",
        "UploadAttachment",
        "SendAttachmentMessage",
    ]


@pytest.mark.parametrize("mode", ["mcp", "repeated"])
async def test_cancel_before_reservation_commits_permits_retry(
    settings: Settings,
    mode: str,
) -> None:
    loop = asyncio.get_running_loop()
    reserving = asyncio.Event()
    resume = threading.Event()

    def clock() -> datetime:
        loop.call_soon_threadsafe(reserving.set)
        if not resume.wait(timeout=5):
            raise TimeoutError
        return datetime(2026, 1, 1, tzinfo=UTC)

    photon = Photon([{"message": {"guid": "sent"}}])
    outbox = Outbox(
        Connection(settings, photon.connect), Ledger(settings, clock)
    )

    async def send() -> None:
        await outbox.send("a", key="k")

    async with asyncio.timeout(5):
        if mode == "mcp":
            async with anyio.create_task_group() as group:
                group.start_soon(send)
                await reserving.wait()
                group.cancel_scope.cancel()
                resume.set()
        else:
            task = asyncio.create_task(send())
            await reserving.wait()
            task.cancel()
            loop.call_soon(task.cancel)
            loop.call_soon(resume.set)
            with pytest.raises(asyncio.CancelledError):
                await task
    assert await photon.outbox(settings).send("a", key="k") == "sent"
    assert len(photon.requests) == 1


async def test_cancel_during_send_blocks_retry(settings: Settings) -> None:
    photon = Photon([asyncio.get_running_loop().create_future()])
    task = asyncio.create_task(photon.outbox(settings).send("a", key="k"))
    async with asyncio.timeout(5):
        await photon.waiting.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    with pytest.raises(UncertainError):
        await photon.outbox(settings).send("a", key="k")
    assert len(photon.requests) == 1


@pytest.mark.parametrize("accepted", [True, False])
async def test_cancel_after_dispatch_preserves_known_outcome(
    settings: Settings, *, accepted: bool
) -> None:
    loop = asyncio.get_running_loop()
    response = loop.create_future()
    photon = Photon([response, {"message": {"guid": "retried"}}])
    # Keep the final SQLite transaction queued until after cancellation.
    loop.set_default_executor(ThreadPoolExecutor(max_workers=1))
    task = asyncio.create_task(photon.outbox(settings).send("a", key="k"))
    async with asyncio.timeout(5):
        await photon.waiting.wait()
        release = threading.Event()
        blocked = loop.run_in_executor(None, release.wait, 5)
        if accepted:
            response.set_result({"message": {"guid": "accepted"}})
        else:
            response.set_exception(RefusedError("declined"))
        loop.call_soon(task.cancel)
        loop.call_soon(lambda: loop.call_soon(release.set))
        with pytest.raises(asyncio.CancelledError):
            await task
        assert await blocked
    receipt = await photon.outbox(settings).send("a", key="k")
    assert receipt == ("accepted" if accepted else "retried")
    assert len(photon.requests) == (1 if accepted else 2)


async def test_receipt_failure_warns_against_resending(
    settings: Settings,
) -> None:
    class FullDisk(Ledger):
        @override
        def sent(self, intent: Intent, receipt: str) -> None:
            raise PhotonError("unavailable")

    photon = Photon([{"message": {"guid": "known-guid"}}])
    outbox = Outbox(Connection(settings, photon.connect), FullDisk(settings))
    with pytest.raises(
        PhotonError, match=r"accepted.*known-guid.*Do not resend"
    ):
        await outbox.send("hello", key="k")
    with pytest.raises(UncertainError):
        await photon.outbox(settings).send("hello", key="k")


@pytest.mark.parametrize("thread", [False, True])
async def test_reply_is_bound_to_delivered_ref_and_original_text(
    settings: Settings, *, thread: bool
) -> None:
    photon = Photon([{}, {"message": {"guid": "answer"}}, PhotonError("busy")])
    outbox = photon.outbox(settings)
    with pytest.raises(PhotonError):
        await outbox.reply("unknown", "hello")
    outbox.ledger.remember([("first", [])])
    await outbox.connection.typing(active=True)
    assert await outbox.reply("first", "🐈 **hi**", thread=thread) == "answer"
    assert [method for method, _ in photon.requests] == [
        "SetTyping",
        "SendTextMessage",
        "SetTyping",
    ]
    fields = photon.requests[1][1]
    assert fields["text"] == "🐈 hi"
    assert fields["formatting"] == [{"type": "bold", "start": 3, "length": 2}]
    if thread:
        assert fields["replyTo"] == {"messageGuid": "first"}
    else:
        assert "replyTo" not in fields
    assert photon.requests[-1][1]["isTyping"] is False
    offline = photon.outbox(settings)
    assert await offline.reply("first", "🐈 **hi**") == "answer"
    with pytest.raises(PhotonError):
        await offline.reply("first", "🐈 hi")


async def test_key_is_per_tool_and_attachment_content(
    settings: Settings,
) -> None:
    photon = Photon(
        [
            {"message": {"guid": "text"}},
            {"attachment": {"guid": "upload"}},
            {"message": {"guid": "file"}},
        ]
    )
    outbox = photon.outbox(settings)
    assert await outbox.send("hello", key="a") == "text"
    assert await outbox.send_attachment("x", "YQ==", key="a") == "file"
    offline = photon.outbox(settings)
    assert await offline.send("hello", key="a") == "text"
    assert await offline.send_attachment("x", "YQ==", key="a") == "file"
    for name, data in [("x", "Yg=="), ("y", "YQ==")]:
        with pytest.raises(PhotonError):
            await offline.send_attachment(name, data, key="a")
    assert photon.requests[1] == (
        "UploadAttachment",
        {"fileName": "x", "data": "YQ=="},
    )
    method, fields = photon.requests[2]
    assert method == "SendAttachmentMessage"
    assert fields["chatGuid"] == "any;-;+15550101111"
    assert fields["attachment"] == {"attachmentGuid": "upload"}


async def test_unkeyed_sends_are_independent(settings: Settings) -> None:
    photon = Photon([{"message": {"guid": "a"}}, {"message": {"guid": "b"}}])
    outbox = photon.outbox(settings)
    assert await outbox.send("hello") == "a"
    assert await outbox.send("hello") == "b"
    first, second = [fields for _, fields in photon.requests]
    assert first["clientMessageId"] != second["clientMessageId"]
    assert "replyTo" not in first
    photon.responses.append(PhotonError("offline"))
    with pytest.raises(PhotonError, match="offline"):
        await outbox.send_attachment("file", "YQ==")
    assert not outbox.ledger.path.exists()


async def test_invalid_inputs_fail_offline(settings: Settings) -> None:
    outbox = Photon([]).outbox(settings)
    with pytest.raises(PhotonError):
        await outbox.send("a", key=" ")
    for name in ("", "../x", "a\\b", "a\0b"):
        with pytest.raises(PhotonError):
            await outbox.send_attachment(name, "YQ==")


async def test_refusal_releases_key(settings: Settings) -> None:
    photon = Photon([RefusedError("invalid"), {"message": {"guid": "sent"}}])
    outbox = photon.outbox(settings)
    with pytest.raises(RefusedError):
        await outbox.send("wrong", key="k")
    assert await outbox.send("corrected", key="k") == "sent"


@pytest.mark.parametrize(
    "failed", [PhotonError("offline"), {}, {"message": {"guid": ""}}]
)
async def test_missing_receipt_blocks_retry(
    settings: Settings, failed: PhotonError | Object
) -> None:
    photon = Photon([failed])
    with pytest.raises(UncertainError):
        await photon.outbox(settings).send("a", key="k")
    with pytest.raises(UncertainError):
        await photon.outbox(settings).send("a", key="k")
    assert len(photon.requests) == 1


@pytest.mark.parametrize(
    "failed",
    [
        PhotonError("offline"),
        {},
        {"attachment": {"guid": ""}},
        {
            "attachment": {
                "guid": "a",
                "transferState": "TRANSFER_STATE_FAILED",
            }
        },
        {
            "attachment": {
                "guid": "a",
                "transferState": "TRANSFER_STATE_UNAVAILABLE",
            }
        },
    ],
)
async def test_failed_upload_releases_key(
    settings: Settings, failed: PhotonError | Object
) -> None:
    photon = Photon(
        [
            failed,
            {"attachment": {"guid": "file"}},
            {"message": {"guid": "sent"}},
        ]
    )
    outbox = photon.outbox(settings)
    with pytest.raises(PhotonError):
        await outbox.send_attachment("a", "YQ==", key="k")
    assert [method for method, _ in photon.requests] == ["UploadAttachment"]
    assert await outbox.send_attachment("a", "YQ==", key="k") == "sent"


async def test_tapback_attempt_survives_refusal_and_restart(
    settings: Settings,
) -> None:
    now = datetime(2026, 1, 1, tzinfo=UTC)
    photon = Photon(
        [
            {"message": {"guid": "text"}},
            RefusedError("invalid"),
            {"message": {"guid": "sent"}},
        ]
    )
    connection = Connection(settings, photon.connect)
    outbox = Outbox(connection, Ledger(settings, lambda: now))
    with pytest.raises(PhotonError):
        await outbox.react("unknown", "👍")
    outbox.ledger.remember([("one", []), ("two", [])])
    assert await outbox.send("hello") == "text"
    with pytest.raises(RefusedError):
        await outbox.react("one", "👍")
    outbox = Outbox(connection, Ledger(settings, lambda: now))
    now += timedelta(seconds=60, microseconds=-1)
    with pytest.raises(PhotonError):
        await outbox.react("two", "❤️")
    now += timedelta(microseconds=1)
    with pytest.raises(PhotonError):
        await outbox.react("one", "❤️")
    assert await outbox.react("two", "❤️") == "sent"
    method, fields = photon.requests[-1]
    assert method == "SetReaction"
    assert fields["target"] == {
        "chatGuid": "any;-;+15550101111",
        "messageGuid": "two",
    }
    assert fields["reaction"] == {"kind": "MESSAGE_REACTION_KIND_LOVE"}
    assert fields["isSet"] is True
    assert len(photon.requests) == 3


@pytest.mark.parametrize("cancel", [False, True])
async def test_competing_send_keeps_the_winners_receipt(
    settings: Settings,
    *,
    cancel: bool,
) -> None:
    loop = asyncio.get_running_loop()
    ready = asyncio.Event()
    resume = threading.Event()

    class PausedLedger(Ledger):
        @override
        def reserve(self, intent: Intent) -> str | None:
            loop.call_soon_threadsafe(ready.set)
            if not resume.wait(timeout=5):
                raise TimeoutError
            return super().reserve(intent)

    photon = Photon([{"message": {"guid": "winner"}}])
    slower = Outbox(
        Connection(settings, photon.connect), PausedLedger(settings)
    )
    task = asyncio.create_task(slower.send("a", key="k"))
    async with asyncio.timeout(5):
        await ready.wait()
        assert await photon.outbox(settings).send("a", key="k") == "winner"
        if cancel:
            task.cancel()
            resume.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            resume.set()
            assert await task == "winner"
    assert await photon.outbox(settings).send("a", key="k") == "winner"
    assert len(photon.requests) == 1
