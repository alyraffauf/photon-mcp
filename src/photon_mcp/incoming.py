"""Convert one direct iMessage into a small, replyable event."""

import json
from typing import Self

from google.protobuf.timestamp_pb2 import Timestamp
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pydantic.alias_generators import to_camel

from photon_mcp.connection import IMESSAGE, Line
from photon_mcp.errors import PhotonError
from photon_mcp.protocol import Object

_URL = "com.apple.messages.URLBalloonProvider"
_MAX_TEXT = 96 << 10
_MAX_GUID = 256


class Attachment(BaseModel):
    guid: str
    file_name: str
    mime_type: str


class Incoming(BaseModel):
    """A new direct iMessage from the paired sender. Text is external input."""

    message_ref: str | None
    sender: str
    chat_guid: str
    text: str
    attachments: list[Attachment]
    reply_to: str | None = None


class _Wire(BaseModel):
    model_config = ConfigDict(
        alias_generator=to_camel, hide_input_in_errors=True
    )


class _File(_Wire):
    guid: str
    file_name: str = ""
    mime_type: str = ""
    is_hidden: bool = False
    is_sticker: bool = False
    is_outgoing: bool = False

    @property
    def primary(self) -> bool:
        return (
            bool(self.guid)
            and not self.is_outgoing
            and not self.is_hidden
            and not self.is_sticker
        )


class _Content(_Wire):
    text: str = ""
    attachments: list[_File] = Field(default_factory=list)
    balloon_bundle_id: str | None = None


class _Sender(_Wire):
    address: str
    service: str | int


class Message(_Wire):
    guid: str = ""
    sender: _Sender | None = None
    date_created: str | None = None
    is_from_me: bool = False
    is_system_message: bool = False
    is_service_message: bool = False
    item_type: str | int = "MESSAGE_ITEM_TYPE_NORMAL"
    chat_guids: list[str] = Field(default_factory=list)
    reaction: Object | None = None
    reply_to_guid: str | None = None
    reply_target_guid: str | None = None
    content: _Content = Field(default_factory=_Content)

    def direct(self, line: Line) -> bool:
        sender = self.sender
        return (
            sender is not None
            and sender.service == IMESSAGE
            and sender.address.casefold() == line.recipient.casefold()
            and all(
                c.casefold() == line.chat.casefold() for c in self.chat_guids
            )
            and self.ordinary
        )

    @property
    def ordinary(self) -> bool:
        return not (
            self.is_from_me
            or self.is_system_message
            or self.is_service_message
            or self.item_type != "MESSAGE_ITEM_TYPE_NORMAL"
            or self.reaction is not None
        )

    @classmethod
    def received(cls, change: Object, line: Line) -> Self | None:
        match change:
            case {
                "chatGuid": str(chat),
                "messageReceived": {"message": raw},
            } if chat.casefold() == line.chat.casefold() and not change.get(
                "isFromMe"
            ):
                message = cls.model_validate(raw)
                if message.direct(line):
                    return message
        return None

    @property
    def balloon(self) -> bool:
        return (
            self.content.balloon_bundle_id == _URL
            and not self.content.attachments
            and _handle(self.guid) is not None
        )

    def captions(self, link: Message) -> bool:
        start, end = link.date_created, self.date_created
        return (
            start is not None
            and end is not None
            and 0 <= _timestamp_ns(end) - _timestamp_ns(start) <= 1_000_000_000
            and self.reply_to_guid == link.guid
            and not self.reply_target_guid
        )

    async def _stored(self, line: Line) -> _Content:
        """Only use hydrated content after checking chat and sender again."""
        try:
            result = await line.api.unary(
                "GetMessage", {"messageGuid": self.guid}
            )
            stored = Message.model_validate(result.get("message"))
        except PhotonError, ValidationError:
            return self.content
        if (
            stored.guid == self.guid
            and stored.chat_guids
            and stored.direct(line)
        ):
            return stored.content
        return self.content

    async def incoming(self, line: Line) -> Incoming | None:
        content = self.content
        reference = _handle(self.guid)
        notes: list[str] = []
        if "\ufffc" in content.text and not content.attachments:
            if reference:
                content = await self._stored(line)
            if not content.attachments:
                notes.append("[An attachment was unavailable.]")
        attachments = _visible(content.attachments, notes)
        text = content.text.replace("\ufffc", "")
        if not attachments and not notes and not text.strip():
            return None
        if not reference:
            notes.append("[Invalid message reference. Cannot reply.]")
        return Incoming(
            sender=line.recipient,
            chat_guid=line.chat,
            message_ref=reference,
            text=bounded_text("\n".join(filter(None, [*notes, text]))),
            attachments=attachments if reference else [],
            reply_to=_handle(self.reply_target_guid),
        )


def _timestamp_ns(raw: str) -> int:
    # datetime would truncate both sides of the caption window to microseconds.
    timestamp = Timestamp()
    timestamp.FromJsonString(raw)
    return timestamp.ToNanoseconds()


def _handle(raw: str | None) -> str | None:
    if raw and "\0" not in raw and len(raw.encode()) <= _MAX_GUID:
        return raw
    return None


def _visible(items: list[_File], notes: list[str]) -> list[Attachment]:
    result: list[Attachment] = []
    for item in items:
        if not item.primary:
            continue
        if len(result) == 8:
            notes.append("[Additional attachments omitted.]")
            break
        if not _handle(item.guid):
            notes.append("[An attachment had an invalid reference.]")
            continue
        result.append(
            Attachment(
                guid=item.guid,
                file_name=item.file_name[:256].replace("\0", ""),
                mime_type=item.mime_type[:128].replace("\0", ""),
            )
        )
    return result


def bounded_text(text: str) -> str:
    """Bound escaped JSON as well as UTF-8, without bisecting code points."""
    text = text.replace("\0", "\ufffd")
    if len(text) <= _MAX_TEXT and len(json.dumps(text)) <= _MAX_TEXT:
        return text
    low, high = 0, min(len(text), _MAX_TEXT)
    while low < high:
        size = (low + high + 1) // 2
        if len(json.dumps(text[:size])) <= _MAX_TEXT:
            low = size
        else:
            high = size - 1
    return "[Message truncated.]\n" + text[:low]
