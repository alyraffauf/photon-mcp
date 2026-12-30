"""Receipt and admission state must survive a restart and stay per pairing."""

from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
from hypothesis import given, strategies as st
from pydantic import SecretStr

from photon_mcp.config import Advanced, Settings
from photon_mcp.errors import PhotonError, UncertainError
from photon_mcp.ledger import Intent, Ledger


def ledger(path: Path, session: str = "one") -> Ledger:
    pair = Advanced(
        "example.org:443", "+15550101111", SecretStr("test-token"), session
    )
    return Ledger(Settings(pair, path))


@given(
    st.lists(
        st.tuples(
            st.sampled_from(["one", "two"]),
            st.sampled_from(["a", "b"]),
            st.sampled_from(["red", "blue"]),
            st.sampled_from(["sent", "refused", "lost"]),
        ),
        min_size=3,
        max_size=8,
    )
)
def test_reopened_receipts_match_delivery_history(
    operations: list[tuple[str, str, str, str]],
) -> None:
    records: dict[tuple[str, str], tuple[str, str | None]] = {}
    with TemporaryDirectory() as directory:
        for index, (session, key, text, outcome) in enumerate(operations):
            store = ledger(Path(directory), session)
            intent = Intent("send", key, text)
            previous = records.get((session, key))
            if previous is not None:
                original, receipt = previous
                if original != text:
                    with pytest.raises(PhotonError) as conflict:
                        store.reserve(intent)
                    assert type(conflict.value) is PhotonError
                elif receipt is None:
                    with pytest.raises(UncertainError):
                        store.reserve(intent)
                else:
                    assert store.reserve(intent) == receipt
                continue
            assert store.reserve(intent) is None
            if outcome == "refused":
                store.release(intent)
            elif outcome == "sent":
                receipt = f"message-{index}"
                store.sent(intent, receipt)
                records[session, key] = text, receipt
            else:
                records[session, key] = text, None


def test_only_admitted_message_attachment_pairs_authorize_photos(
    tmp_path: Path,
) -> None:
    store = ledger(tmp_path)
    store.remember([])
    store.remember([("first", ["cat"]), ("second", ["dog"])])
    store.remember([("first", ["cat", "duck"])])
    ledger(tmp_path).require_photo("first", "duck")
    ledger(tmp_path).require_photo("first", "cat")
    for message, attachment in [
        ("first", "dog"),
        ("second", ""),
        ("?", "cat"),
    ]:
        with pytest.raises(PhotonError):
            store.require_photo(message, attachment)
    other = ledger(tmp_path, "two")
    with pytest.raises(PhotonError):
        other.require_photo("first", "cat")
    with pytest.raises(PhotonError):
        other.reserve(Intent("reply", "first", "answer"))


def test_another_account_at_the_same_host_starts_fresh(tmp_path: Path) -> None:
    first = ledger(tmp_path)
    pair = first.settings.pair
    assert isinstance(pair, Advanced)
    second = Ledger(
        Settings(replace(pair, token=SecretStr("other")), tmp_path)
    )
    first.remember([("private", ["photo"])])
    intent = Intent("send", "key", "text")
    first.reserve(intent)
    first.sent(intent, "receipt")
    assert second.lookup(intent) is None
    with pytest.raises(PhotonError):
        second.require_photo("private", "photo")
    with pytest.raises(PhotonError):
        second.reserve(Intent("reply", "private", "text"))


def test_private_database_omits_payload_and_send_key(tmp_path: Path) -> None:
    store = ledger(tmp_path)
    intent = Intent("send", "private-key", "private-text")
    store.reserve(intent)
    store.sent(intent, "sent")
    path = tmp_path / "receipts.sqlite3"
    assert path.stat().st_mode & 0o077 == 0
    data = path.read_bytes()
    for secret in (b"private-key", b"private-text", b"test-token"):
        assert secret not in data
    path.chmod(0o640)
    with pytest.raises(PhotonError):
        store.lookup(intent)


def test_bad_database_prevents_delivery(tmp_path: Path) -> None:
    path = tmp_path / "receipts.sqlite3"
    path.write_bytes(b"broken database")
    path.chmod(0o600)
    with pytest.raises(PhotonError):
        ledger(tmp_path).reserve(Intent("send", "k", "hello"))
