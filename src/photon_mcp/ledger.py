"""Cross-process idempotency for paired sends and received message handles."""

import hashlib
import os
import sqlite3
import stat
from collections.abc import Callable, Generator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Literal

from photon_mcp.ambient import utc_now
from photon_mcp.config import Settings
from photon_mcp.errors import AccessDeniedError, PhotonError, UncertainError

type Action = Literal["send", "reply", "react", "attachment"]
type Received = tuple[str, Sequence[str]]

_SCHEMA = """
CREATE TABLE IF NOT EXISTS assignments (
    pairing TEXT PRIMARY KEY,
    scope TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS incoming (
    scope TEXT NOT NULL,
    guid TEXT NOT NULL,
    attachment TEXT NOT NULL,
    PRIMARY KEY (scope, guid, attachment)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS deliveries (
    scope TEXT NOT NULL,
    action TEXT NOT NULL,
    reference TEXT NOT NULL,
    digest TEXT NOT NULL,
    attempted REAL NOT NULL,
    receipt TEXT,
    PRIMARY KEY (scope, action, reference)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS cooldown ON deliveries (scope, action, attempted);
"""


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


@dataclass(frozen=True, slots=True)
class Intent:
    action: Action
    reference: str
    payload: str


def _prepare(path: Path) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise PhotonError("Expected a private Photon state database")
    finally:
        os.close(fd)


class Ledger:
    """Call on a worker thread. No transaction spans a network operation."""

    def __init__(
        self, settings: Settings, clock: Callable[[], datetime] = utc_now
    ) -> None:
        self.settings = settings
        self.pairing = settings.scope
        self.path = settings.state / "receipts.sqlite3"
        self.clock = clock

    def _open(self) -> sqlite3.Connection:
        _prepare(self.path)
        return sqlite3.connect(self.path, timeout=5)

    @contextmanager
    def _transaction(
        self, *, write: bool = True
    ) -> Generator[sqlite3.Connection]:
        try:
            with closing(self._open()) as db:
                db.executescript(_SCHEMA)
                db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                yield db
                db.commit()
        except OSError, sqlite3.Error:
            raise PhotonError("Cannot access Photon delivery state") from None

    def _scope(self, db: sqlite3.Connection) -> str:
        if self.settings.discovers_line:
            row = db.execute(
                "SELECT scope FROM assignments WHERE pairing=?",
                (self.pairing,),
            ).fetchone()
            if row:
                return row[0]
        return self.pairing

    def bind(self, assigned: str | None) -> None:
        """Pin the discovered line across restarts and offline retries."""
        scope = self.settings.scope_for(assigned)
        with self._transaction() as db:
            self.settings.check_pairing()
            db.execute(
                "INSERT OR IGNORE INTO assignments VALUES (?, ?)",
                (self.pairing, scope),
            )
            if self._scope(db) != scope:
                raise AccessDeniedError(
                    "Spectrum line changed. Check the pairing and run setup."
                )

    def remember(self, messages: Sequence[Received]) -> None:
        """Record only the handles that were admitted to this event page."""
        if not messages:
            return
        with self._transaction() as db:
            self.settings.check_pairing()
            scope = self._scope(db)
            db.executemany(
                "INSERT OR IGNORE INTO incoming VALUES (?, ?, ?)",
                (
                    (scope, guid, item)
                    for guid, attachments in messages
                    for item in ("", *attachments)
                ),
            )

    def require_photo(self, guid: str, attachment: str) -> None:
        with self._transaction(write=False) as db:
            if not attachment or not self._known(db, guid, attachment):
                raise PhotonError("Unknown attachment for this message")

    def _known(
        self, db: sqlite3.Connection, guid: str, attachment: str = ""
    ) -> bool:
        return (
            db.execute(
                """SELECT 1 FROM incoming
                   WHERE scope=? AND guid=? AND attachment=?""",
                (self._scope(db), guid, attachment),
            ).fetchone()
            is not None
        )

    def _key(
        self, db: sqlite3.Connection, intent: Intent
    ) -> tuple[str, Action, str]:
        return self._scope(db), intent.action, _digest(intent.reference)

    def _previous(self, db: sqlite3.Connection, intent: Intent) -> str | None:
        if intent.action in {"reply", "react"} and not self._known(
            db, intent.reference
        ):
            raise PhotonError("Unknown incoming message reference")
        prior = db.execute(
            """SELECT digest, receipt FROM deliveries
               WHERE scope=? AND action=? AND reference=?""",
            self._key(db, intent),
        ).fetchone()
        if prior is None:
            return None
        if intent.action == "react":
            raise PhotonError("A Tapback was already attempted")
        digest, receipt = prior
        if digest != _digest(intent.payload):
            raise PhotonError("This reference already has a different message")
        if receipt is None:
            raise UncertainError
        return receipt

    def lookup(self, intent: Intent) -> str | None:
        with self._transaction(write=False) as db:
            self.settings.check_pairing()
            return self._previous(db, intent)

    def reserve(self, intent: Intent) -> str | None:
        """Commit before sending. A missing receipt blocks unsafe retries."""
        with self._transaction() as db:
            self.settings.check_pairing()
            if receipt := self._previous(db, intent):
                return receipt
            now = self.clock().timestamp()
            if (
                intent.action == "react"
                and db.execute(
                    """SELECT 1 FROM deliveries
                   WHERE scope=? AND action='react' AND attempted>? LIMIT 1""",
                    (self._scope(db), now - 60),
                ).fetchone()
            ):
                raise PhotonError("Only one Tapback per minute is allowed")
            db.execute(
                """INSERT INTO deliveries VALUES (?, ?, ?, ?, ?, NULL)""",
                (*self._key(db, intent), _digest(intent.payload), now),
            )
        return None

    def release(self, intent: Intent) -> None:
        with self._transaction() as db:
            db.execute(
                """DELETE FROM deliveries
                   WHERE scope=? AND action=? AND reference=?
                   AND receipt IS NULL""",
                self._key(db, intent),
            )

    def sent(self, intent: Intent, receipt: str) -> None:
        with self._transaction() as db:
            db.execute(
                """UPDATE deliveries SET receipt=?
                   WHERE scope=? AND action=? AND reference=?""",
                (receipt, *self._key(db, intent)),
            )
