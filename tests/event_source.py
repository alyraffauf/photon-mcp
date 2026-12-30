"""Scripted Photon streams with real cursors, readers and delivery state."""

from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from pathlib import Path

from pydantic import SecretStr

from photon_mcp.config import Advanced, Settings
from photon_mcp.connection import Connection, Line, Route
from photon_mcp.errors import PhotonError
from photon_mcp.events import Readers
from photon_mcp.ledger import Ledger
from photon_mcp.protocol import Object

NOW = datetime(2026, 12, 29, tzinfo=UTC)
SENDER = "alice@example.org"
CHAT = f"any;-;{SENDER}"


class History:
    def __init__(self, state: Path) -> None:
        pair = Advanced("test.invalid", SENDER, SecretStr("test"))
        self.settings = Settings(pair, state)
        self.connection = Connection(self.settings, self.connect)
        self.line = Line(self, CHAT, SENDER)
        self.ledger = Ledger(self.settings)
        self.now = NOW
        self.readers = Readers(self.connection, self.ledger, lambda: self.now)
        self.frames: list[Object | PhotonError] = []
        self.stored: dict[str, Object | PhotonError] = {}
        self.requests: list[Object] = []
        self.closed = 0
        self.load()

    async def connect(self, settings: Settings) -> Route:
        assert settings == self.settings
        return Route(self, shared=True)

    async def unary(self, method: str, fields: Object) -> Object:
        assert method == "GetMessage"
        result = self.stored[str(fields["messageGuid"])]
        if isinstance(result, PhotonError):
            raise result
        return result

    def load(self, *changes: Object) -> None:
        head = changes[-1]["sequence"] if changes else "0"
        self.frames = [*changes, {"complete": {"headSequence": head}}]

    async def stream(
        self, method: str, fields: Object
    ) -> AsyncGenerator[Object]:
        assert method == "CatchUpEvents"
        self.requests.append(fields)
        after = int(str(fields.get("afterSequence", -1)))
        try:
            for frame in self.frames:
                if isinstance(frame, PhotonError):
                    raise frame
                sequence = frame.get("sequence")
                if sequence is None or int(str(sequence)) > after:
                    yield frame
        finally:
            self.closed += 1

    async def close(self) -> None:
        assert self.closed == len(self.requests)
