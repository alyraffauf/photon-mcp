"""Paired writes share one durable reservation path."""

import asyncio
import hashlib
import uuid
from collections.abc import Coroutine
from contextlib import suppress
from dataclasses import dataclass
from typing import Literal

lazy import anyio

from photon_mcp.connection import Connection, Line
from photon_mcp.errors import (
    PhotonError,
    PreparationCancelledError,
    RefusedError,
    UncertainError,
)
from photon_mcp.formatting import format_text, reaction
from photon_mcp.ledger import Intent, Ledger
from photon_mcp.media import unbase64
from photon_mcp.protocol import Object


def _keyed(
    action: Literal["send", "attachment"], key: str | None, payload: str
) -> Intent | None:
    if key is None:
        return None
    if not key.strip():
        raise PhotonError("A send key must be nonempty")
    return Intent(action, f"key:{key}", payload)


def _text(text: str) -> Object:
    message, spans = format_text(text)
    return {"text": message, "formatting": spans}


def _guid(response: Object) -> str:
    match response:
        case {"message": {"guid": str(guid)} as message} if guid:
            # Apple can report a send error inside a successful gRPC reply.
            if not message.get("sendErrorCode"):
                return guid
    raise UncertainError


async def _finish(write: Coroutine[object, object, None]) -> None:
    """Finish a known outcome even if the client stops waiting."""
    task = asyncio.create_task(write)
    try:
        await asyncio.shield(task)
    except asyncio.CancelledError:
        # AnyIO cancellation persists. Repeated Task.cancel() can also
        # interrupt the wait, but must never cancel the SQLite worker.
        with anyio.CancelScope(shield=True):
            while not task.done():
                with suppress(asyncio.CancelledError):
                    await asyncio.shield(task)
            task.result()
        raise


async def _upload(line: Line, fields: Object) -> Object:
    result = await line.api.unary("UploadAttachment", fields)
    match result:
        case {"attachment": {"guid": str(guid)} as attachment} if guid:
            if attachment.get("transferState") in (
                "TRANSFER_STATE_FAILED",
                "TRANSFER_STATE_UNAVAILABLE",
            ):
                raise PhotonError("Photon could not transfer the attachment")
            return {"attachment": {"attachmentGuid": guid}}
        case _:
            raise PhotonError("Missing Photon upload receipt")


@dataclass(slots=True)
class Outbox:
    connection: Connection
    ledger: Ledger

    async def send(self, text: str, *, key: str | None = None) -> str:
        """Send a new iMessage. Reuse a stable key and text to retry safely."""
        return await self._deliver(
            _keyed("send", key, text), "SendTextMessage", _text(text)
        )

    async def reply(
        self, message_ref: str, text: str, *, thread: bool = False
    ) -> str:
        """Answer a received message once. Set thread to reply inline."""
        fields = _text(text)
        if thread:
            fields["replyTo"] = {"messageGuid": message_ref}
        receipt = await self._deliver(
            Intent("reply", message_ref, text), "SendTextMessage", fields
        )
        with suppress(PhotonError):
            await self.connection.stop_typing()
        return receipt

    async def react(self, message_ref: str, emoji: str) -> str:
        """Tap back once per incoming message and at most once per minute."""
        return await self._deliver(
            Intent("react", message_ref, emoji),
            "SetReaction",
            {"reaction": reaction(emoji), "isSet": True},
        )

    async def send_attachment(
        self, file_name: str, data: str, *, key: str | None = None
    ) -> str:
        """Send base64 file content to the paired chat, up to 25 MiB."""
        if not file_name.strip() or any(c in file_name for c in "/\\\0"):
            raise PhotonError("Expected a plain file name")
        digest = hashlib.sha256(unbase64(data)).hexdigest()
        return await self._deliver(
            _keyed("attachment", key, f"{file_name}:{digest}"),
            "SendAttachmentMessage",
            {"fileName": file_name, "data": data},
        )

    async def _reserve(self, intent: Intent) -> str | None:
        # Cancelling to_thread cannot stop a SQLite commit already in progress.
        pending = asyncio.create_task(
            asyncio.to_thread(self.ledger.reserve, intent)
        )

        async def rollback() -> None:
            # A competing caller may have won the reservation.
            if await pending is None:
                await asyncio.to_thread(self.ledger.release, intent)

        try:
            return await asyncio.shield(pending)
        except asyncio.CancelledError:
            with suppress(PhotonError):
                await _finish(rollback())
            raise

    async def _release(self, intent: Intent | None) -> None:
        if intent is not None:
            await _finish(asyncio.to_thread(self.ledger.release, intent))

    async def _deliver(
        self, intent: Intent | None, method: str, fields: Object
    ) -> str:
        if intent and (
            cached := await asyncio.to_thread(self.ledger.lookup, intent)
        ):
            return cached
        line = await self.connection.line()
        if intent and (cached := await self._reserve(intent)):
            return cached
        if method == "SendAttachmentMessage":
            # Even a lost upload response cannot have delivered a message.
            try:
                fields = await _upload(line, fields)
            except asyncio.CancelledError, PhotonError:
                await self._release(intent)
                raise
        if intent and intent.action == "react":
            fields["target"] = {
                "chatGuid": line.chat,
                "messageGuid": intent.reference,
            }
        else:
            fields["chatGuid"] = line.chat
        return await self._dispatch(line, intent, method, fields)

    async def _dispatch(
        self, line: Line, intent: Intent | None, method: str, fields: Object
    ) -> str:
        fields["clientMessageId"] = str(uuid.uuid4())
        try:
            response = await line.api.unary(method, fields)
        except PreparationCancelledError:
            await self._release(intent)
            raise
        except RefusedError:
            if intent and intent.action != "react":
                await self._release(intent)
            raise
        except PhotonError:
            raise UncertainError from None
        receipt = _guid(response)
        if intent:
            try:
                await _finish(
                    asyncio.to_thread(self.ledger.sent, intent, receipt)
                )
            except PhotonError:
                raise PhotonError(
                    f"Photon accepted {receipt}. "
                    "Could not save its receipt. Do not resend."
                ) from None
        return receipt
