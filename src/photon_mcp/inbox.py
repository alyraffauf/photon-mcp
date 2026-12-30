"""A replay page can hold one Apple URL balloon for the following caption."""

import asyncio
from contextlib import aclosing
from dataclasses import dataclass, field

from fastmcp_events import EventBatch

from photon_mcp.connection import Line
from photon_mcp.incoming import Incoming, Message, bounded_text
from photon_mcp.ledger import Ledger, Received
from photon_mcp.replay import Change, Page


@dataclass(slots=True)
class Letter:
    change: Change
    message: Message
    payload: Incoming


@dataclass(slots=True)
class Inbox:
    line: Line
    page: Page
    link: Letter | None = None
    handles: list[Received] = field(default_factory=list)

    async def read(self, ledger: Ledger) -> EventBatch:
        result = await self._collect()
        await asyncio.to_thread(ledger.remember, self.handles)
        return result

    async def _collect(self) -> EventBatch:
        async with aclosing(self.page.replay(self.line.api)) as stream:
            async for change in stream:
                if not await self._receive(change):
                    return self.page.finish(more=True)
        return self._finish()

    async def _receive(self, change: Change) -> bool:
        if change.domain == "messageChanged":
            message = Message.received(change.value, self.line)
            if (
                message
                and not self.page.expired(change)
                and (payload := await message.incoming(self.line))
            ):
                return self._accept(Letter(change, message, payload))
        if self.link is None:
            self.page.after = change.sequence
        return True

    def _accept(self, letter: Letter) -> bool:
        if self.link:
            link, self.link = self.link, None
            if letter.message.captions(link.message):
                letter.payload.text = bounded_text(
                    f"{link.payload.text}\n{letter.payload.text}"
                )
                return self._post(letter)
            if not self._post(link):
                return False
        if letter.message.balloon:
            self.link = letter
            return True
        return self._post(letter)

    def _post(self, letter: Letter) -> bool:
        payload = letter.payload
        ref = payload.message_ref
        # Reserve the lost- prefix for events without a reply handle.
        event_id = ref or f"lost-{letter.change.event_id}"
        if ref and ref.startswith("lost-"):
            event_id = f"lost-{ref}"
        if not self.page.append(
            letter.change, payload.model_dump(mode="json"), event_id
        ):
            return False
        if ref:
            self.handles.append((ref, [a.guid for a in payload.attachments]))
        return True

    def _finish(self) -> EventBatch:
        if self.link:
            sequence = self.link.change.sequence
            if self.page.cursor.pending != sequence:
                # Replay from *before* the balloon on the next poll. No
                # uncommitted message body or process-local state is needed.
                return self.page.finish(pending=sequence)
            if not self._post(self.link):
                return self.page.finish(more=True, pending=sequence)
        return self.page.finish()
