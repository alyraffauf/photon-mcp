"""Compare Photon JSON against independent v1 field tags and wire values."""

import base64

import pytest
from hypothesis import given, strategies as st

from photon_mcp.errors import PhotonError
from photon_mcp.protocol import METHODS, Object, decode, encode


def _varint(value: int) -> bytes:
    groups = bytearray()
    while value > 127:
        groups.append(128 | (value & 127))
        value >>= 7
    groups.append(value)
    return bytes(groups)


@given(
    st.lists(
        st.tuples(
            st.sampled_from(("pageToken", "isRead", "isFromMe")),
            st.sampled_from(("", "0", "-1", "1", "🏔", "\0", '",}')),
        ),
        min_size=1,
        max_size=8,
    )
)
def test_duplicate_scalar_tags_use_last_value_and_keep_explicit_defaults(
    items: list[tuple[str, str]],
) -> None:
    wire = bytearray()
    expected: Object = {}
    for key, value in items:
        if key == "pageToken":
            data = value.encode()
            wire.extend(b"\x12" + _varint(len(data)) + data)
            expected[key] = value
        else:
            wire.extend((32 if key == "isRead" else 24, int(bool(value))))
            expected[key] = bool(value)
    schema = METHODS["ListRecentMessages"].input_type
    assert decode(schema, wire.take_bytes()) == expected


@given(st.integers(0, (1 << 64) - 1))
def test_replay_position_is_an_exact_unsigned_decimal(sequence: int) -> None:
    schema = METHODS["CatchUpEvents"].input_type
    wire = b"\x08" + _varint(sequence)
    fields: Object = {"afterSequence": str(sequence)}
    assert encode(schema, fields) == wire
    assert decode(schema, wire) == fields


@given(
    still=st.binary(min_size=1, max_size=280),
    movie=st.binary(min_size=1, max_size=280),
    url_safe=st.booleans(),
    padded=st.booleans(),
)
def test_nested_uploads_preserve_bytes_in_both_base64_alphabets(
    still: bytes, movie: bytes, *, url_safe: bool, padded: bool
) -> None:
    def render(data: bytes) -> str:
        alphabet = b"-_" if url_safe else None
        text = base64.b64encode(data, altchars=alphabet).decode("ascii")
        return text if padded else text.rstrip("=")

    fields: Object = {
        "fileName": "a",
        "data": render(still),
        "companion": {
            "kind": "COMPANION_KIND_LIVE_PHOTO_VIDEO",
            "data": render(movie),
        },
    }
    sidecar = b"\x0a" + _varint(len(movie)) + movie + b"\x10\x01"
    expected = (
        b"\x0a\x01a\x12"
        + _varint(len(still))
        + still
        + b"\x1a"
        + _varint(len(sidecar))
        + sidecar
    )
    assert encode(METHODS["UploadAttachment"].input_type, fields) == expected


@pytest.mark.parametrize("bad", ["AA=", "x", "a+!", "\0", "a\nbc"])
def test_malformed_companion_cannot_silently_lose_bytes(bad: str) -> None:
    with pytest.raises(PhotonError):
        encode(
            METHODS["UploadAttachment"].input_type,
            {"data": "YQ==", "companion": {"data": bad}},
        )


@given(st.binary(max_size=256), st.integers(1, 127))
def test_truncated_utf8_field_is_rejected(data: bytes, missing: int) -> None:
    partial = b"\x0a" + _varint(len(data) + missing) + data
    with pytest.raises(PhotonError):
        decode(METHODS["GetAddressInfo"].input_type, partial)


def test_out_of_range_sticker_coordinate_is_a_typed_input_error() -> None:
    with pytest.raises(PhotonError):
        encode(
            METHODS["PlaceSticker"].input_type,
            {"placement": {"x": 1 << 1024, "y": 0}},
        )
