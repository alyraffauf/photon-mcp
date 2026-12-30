import asyncio
import base64
import io
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from itertools import product

import pytest
from hypothesis import example, given, strategies as st
from PIL import Image, ImageCms
from pillow_heif import from_bytes

from photon_mcp import media
from photon_mcp.errors import PhotonError
from photon_mcp.protocol import Object


@dataclass
class Attachments:
    frames: list[Object]
    guid: str = "a"
    statuses: list[Object] = field(default_factory=list)
    downloads: int = 0
    closed: int = 0
    sent: int = 0

    async def unary(self, method: str, fields: Object) -> Object:
        assert method == "GetAttachmentInfo"
        assert fields == {"attachmentGuid": self.guid}
        return self.statuses.pop(0)

    async def stream(
        self, method: str, fields: Object
    ) -> AsyncGenerator[Object]:
        assert method == "DownloadAttachment"
        assert fields == {"attachmentGuid": self.guid}
        self.downloads += 1
        try:
            for frame in self.frames:
                self.sent += 1
                yield frame
        finally:
            self.closed += 1

    async def close(self) -> None:
        raise AssertionError("The caller owns the transport")


def transfer(
    primary: list[bytes], companion: list[bytes], guid: str = "a"
) -> list[Object]:
    header: Object = {
        "attachment": {"guid": guid, "totalBytes": str(sum(map(len, primary)))}
    }
    if companion:
        header["companion"] = {"totalBytes": str(sum(map(len, companion)))}
    frames: list[Object] = [{"header": header}]
    for key, chunks in (
        ("primaryChunk", primary),
        ("companionChunk", companion),
    ):
        frames.extend(
            {key: base64.b64encode(chunk).decode()} for chunk in chunks
        )
    return frames


async def test_failed_switch_releases_previous_download() -> None:
    pages = media.AttachmentPages()
    api = Attachments(transfer([b"ab"], []))
    await pages.read(api, "a", primary=True, offset=0, limit=1)

    api.guid = "b"
    api.frames = []
    with pytest.raises(PhotonError):
        await pages.read(api, "b", primary=True, offset=0, limit=1)

    api.guid = "a"
    api.frames = transfer([b"cd"], [])
    page = await pages.read(api, "a", primary=True, offset=1, limit=1)
    assert page["data"] == "ZA=="


_NONEMPTY = st.binary(min_size=1, max_size=32)


@given(
    primary=st.lists(_NONEMPTY, min_size=1, max_size=6),
    companion=st.lists(_NONEMPTY, max_size=6),
    primary_only=st.booleans(),
)
async def test_chunking_preserves_each_track(
    primary: list[bytes], companion: list[bytes], *, primary_only: bool
) -> None:
    api = Attachments(transfer(primary, companion))
    result = await media.download(api, "a", primary_only=primary_only)
    assert result.primary == b"".join(primary)
    assert result.companion == (b"" if primary_only else b"".join(companion))
    assert result.header == api.frames[0]["header"]
    assert api.closed == 1
    if primary_only and companion:
        assert api.sent == 2 + len(primary)


@pytest.mark.parametrize("primary_only", [True, False])
async def test_frame_order_and_completeness(*, primary_only: bool) -> None:
    header, primary, _, companion = transfer([b"p", b"p"], [b"c"])
    frames = {"H": header, "P": primary, "C": companion}
    # Enumerate every order through one frame beyond a complete transfer.
    orders = (
        "".join(keys)
        for size in range(6)
        for keys in product("HPC", repeat=size)
    )
    for order in orders:
        api = Attachments([frames[key] for key in order])
        read = media.download(api, "a", primary_only=primary_only)
        if primary_only and (order == "HPP" or order.startswith("HPPC")):
            result = await read
            assert (result.primary, result.companion) == (b"pp", b"")
        elif order == "HPPC":
            result = await read
            assert (result.primary, result.companion) == (b"pp", b"c")
        else:
            with pytest.raises(PhotonError):
                await read
        assert api.closed == 1


@pytest.mark.parametrize(
    "attachment",
    [
        {"guid": "other", "totalBytes": "1"},
        {"guid": "a", "totalBytes": "-1"},
        {"guid": "a", "totalBytes": str((25 << 20) + 1)},
        {"guid": "a"},
    ],
)
async def test_invalid_header_stops_before_first_chunk(
    attachment: Object,
) -> None:
    api = Attachments(
        [{"header": {"attachment": attachment}}, {"primaryChunk": "YQ=="}]
    )
    with pytest.raises(PhotonError):
        await media.download(api, "a")
    assert api.sent == api.closed == 1


async def test_only_primary_reads_skip_undeclared_motion() -> None:
    frames = transfer([b"a"], [])
    frames.append({"companionChunk": "Yg=="})
    still = await media.download(Attachments(frames), "a", primary_only=True)
    assert still.primary == b"a"
    with pytest.raises(PhotonError, match="companion metadata"):
        await media.download(Attachments(frames), "a")


async def test_download_budget_counts_both_tracks_unless_skipping_motion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(media, "MAX_DOWNLOAD", 4)
    for primary, companion, primary_only in product(
        range(1, 6), range(1, 6), (False, True)
    ):
        frames = transfer([b"a" * primary], [b"b"] * companion)
        read = media.download(
            Attachments(frames), "a", primary_only=primary_only
        )
        size = primary if primary_only else primary + companion
        if size > 4:
            with pytest.raises(PhotonError):
                await read
        else:
            result = await read
            assert result.primary == b"a" * primary
            assert result.companion == (
                b"" if primary_only else b"b" * companion
            )


def test_upload_accepts_only_nonempty_standard_base64_in_decoded_budget(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(media, "MAX_DOWNLOAD", 4)
    assert media.unbase64("+///AA==") == b"\xfb\xff\xff\x00"
    for invalid in (
        "",
        "-___",
        "YQ",
        "YQ==\n",
        "é",
        "AAAAAAA=",
        "AAAAAAAAAAAA",
    ):
        with pytest.raises(PhotonError):
            media.unbase64(invalid)


_PAGE = st.tuples(
    st.sampled_from(("a", "b", "missing")),
    st.booleans(),
    st.integers(0, 4),
    st.integers(1, 5),
)


@given(operations=st.lists(_PAGE | st.none(), min_size=3, max_size=8))
@example(operations=[("a", True, 0, 1), ("a", False, 1, 1), ("a", True, 2, 3)])
@example(operations=[("a", True, 0, 1), ("b", False, 1, 1), ("b", True, 2, 3)])
async def test_pages_slice_decoded_bytes_and_reuse_one_transfer(
    operations: list[tuple[str, bool, int, int] | None],
) -> None:
    pages = media.AttachmentPages()
    api = Attachments([])
    available: set[tuple[str, bool]] = set()
    downloads = 0
    for operation in operations:
        if operation is None:
            pages.clear()
            available.clear()
            continue
        guid, primary, offset, limit = operation
        api.guid = guid
        if guid == "missing":
            api.frames = []
            with pytest.raises(PhotonError):
                await pages.read(
                    api, guid, primary=primary, offset=offset, limit=limit
                )
            available.clear()
            downloads += 1
            assert api.downloads == api.closed == downloads
            continue
        still, motion = (
            (b"abcde", b"12345") if guid == "a" else (b"vwxyz", b"67890")
        )
        api.frames = transfer(
            [still[:2], still[2:]], [motion[:1], motion[1:]], guid
        )
        if offset == 0 or (guid, primary) not in available:
            downloads += 1
            available = {(guid, True), (guid, primary)}
        result = await pages.read(
            api, guid, primary=primary, offset=offset, limit=limit
        )
        selected = still if primary else motion
        chunk = selected[offset : offset + limit]
        end = offset + len(chunk)
        assert result == {
            "header": api.frames[0]["header"],
            "data": base64.b64encode(chunk).decode(),
            "next_offset": end if selected[end:] else None,
        }
        assert api.downloads == api.closed == downloads
        if not selected[end:]:
            available.clear()
    pages.clear()


async def test_missing_component_and_eof_are_not_empty_pages() -> None:
    pages = media.AttachmentPages()
    api = Attachments(transfer([b"a"], []))
    with pytest.raises(PhotonError):
        await pages.read(api, "a", primary=False, offset=0, limit=1)
    with pytest.raises(PhotonError):
        await pages.read(api, "a", primary=True, offset=1, limit=1)


async def test_idle_timer_renews_on_read_then_drops_transfer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pages = media.AttachmentPages()
    api = Attachments(transfer([b"abcd"], []))
    loop = asyncio.get_running_loop()
    now = loop.time()
    monkeypatch.setattr(loop, "time", lambda: now)
    for offset, elapsed, expected in [
        (0, 0, 1),
        (1, 59, 1),
        (2, 59, 1),
        (3, 60, 2),
    ]:
        now += elapsed
        ready = asyncio.Event()
        loop.call_soon(ready.set)
        await ready.wait()
        await pages.read(api, "a", primary=True, offset=offset, limit=1)
        assert api.downloads == expected


def oriented_image(orientation: int, format_name: str) -> bytes:
    image = Image.new("RGB", (128, 64))
    for index, shade in enumerate((32, 96, 160, 224)):
        left, top = (index % 2) * 64, (index // 2) * 32
        image.paste((shade,) * 3, (left, top, left + 64, top + 32))
    metadata = Image.Exif()
    metadata[274] = orientation
    metadata[271] = "private-camera"
    output = io.BytesIO()
    if format_name == "HEIC":
        # Supply raw pixels so the encoder doesn't pre-rotate the source.
        heif = from_bytes("RGB", image.size, image.tobytes())
        heif.save(output, exif=metadata.tobytes())
    else:
        image.save(
            output,
            format_name,
            exif=metadata.tobytes(),
            comment=b"private-camera",
        )
    return output.getvalue()


@pytest.mark.parametrize("format_name", ["PNG", "JPEG", "HEIC", "AVIF"])
def test_preview_orients_each_quadrant_once_and_strips_metadata(
    format_name: str,
) -> None:
    # Source quadrants in reading order are 0, 1, 2, 3.
    layouts = ("0123", "1032", "3210", "2301", "0213", "2031", "3120", "1302")
    for orientation, expected in enumerate(layouts, start=1):
        result = media.jpeg(oriented_image(orientation, format_name))
        with Image.open(io.BytesIO(result)) as preview:
            assert preview.format == "JPEG"
            assert preview.size == (
                (128, 64) if orientation <= 4 else (64, 128)
            )
            assert not preview.getexif()
            pixels = preview.convert("L").tobytes()
            observed = "".join(
                str(pixels[row * preview.width + column] // 64)
                for row in (preview.height // 4, 3 * preview.height // 4)
                for column in (preview.width // 4, 3 * preview.width // 4)
            )
            assert observed == expected
        assert b"private-camera" not in result


@pytest.mark.parametrize(
    ("size", "expected"),
    [((2200, 110), (2000, 100)), ((110, 2200), (100, 2000))],
)
def test_preview_fits_long_edge_and_flattens_transparency_on_white(
    size: tuple[int, int], expected: tuple[int, int]
) -> None:
    output = io.BytesIO()
    image = Image.new("RGBA", size, (255, 0, 0, 0))
    image.paste((0, 0, 0, 255), (0, 0, image.width // 2, image.height))
    image.save(output, "PNG")
    with Image.open(io.BytesIO(media.jpeg(output.getvalue()))) as preview:
        assert preview.size == expected
        assert preview.getpixel((20, 50)) == (0, 0, 0)
        assert preview.getpixel((preview.width - 20, 50)) == (255, 255, 255)


def test_preview_renders_profiled_images_without_embedding_the_profile() -> (
    None
):
    profile = ImageCms.ImageCmsProfile(ImageCms.createProfile("sRGB"))
    for data in (profile.tobytes(), b"invalid-profile"):
        source = io.BytesIO()
        Image.new("RGB", (20, 20), "red").save(source, "PNG", icc_profile=data)
        with Image.open(io.BytesIO(media.jpeg(source.getvalue()))) as result:
            assert "icc_profile" not in result.info
            assert result.getpixel((10, 10)) == pytest.approx(
                (255, 0, 0), abs=2
            )


def test_preview_limits_include_exact_pixel_and_encoded_sizes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = oriented_image(1, "PNG")
    size = len(media.jpeg(source))
    monkeypatch.setattr(media, "MAX_PIXELS", 128 * 64)
    monkeypatch.setattr(media, "MAX_PREVIEW", size)
    assert len(media.jpeg(source)) == size
    monkeypatch.setattr(media, "MAX_PREVIEW", size - 1)
    assert len(media.jpeg(source)) < size
    monkeypatch.setattr(media, "MAX_PREVIEW", 1)
    with pytest.raises(PhotonError):
        media.jpeg(source)
    monkeypatch.setattr(media, "MAX_PREVIEW", size)
    monkeypatch.setattr(media, "MAX_PIXELS", 128 * 64 - 1)
    with pytest.raises(PhotonError):
        media.jpeg(source)


def status(state: str, size: int = 1, guid: str = "a") -> Object:
    return {
        "attachment": {
            "guid": guid,
            "totalBytes": str(size),
            "transferState": f"TRANSFER_STATE_{state}",
        }
    }


async def test_photo_waits_for_readiness_and_skips_motion(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    delays: list[float] = []

    async def advance(delay: float) -> None:
        delays.append(delay)

    monkeypatch.setattr(asyncio, "sleep", advance)
    source = oriented_image(6, "PNG")
    api = Attachments(
        transfer([source], [b"motion", b"tail"]),
        statuses=[
            status("PENDING"),
            status("TRANSFERRING"),
            status("FINISHED", len(source)),
        ],
    )
    result = await media.photo(api, "a")
    assert delays == [0.5, 0.5]
    assert not api.statuses
    assert api.closed == 1 and api.sent == 3
    with Image.open(io.BytesIO(result)) as preview:
        assert preview.size == (64, 128)


@pytest.mark.parametrize(
    "info",
    [
        status("FAILED"),
        status("UNKNOWN"),
        status("UNAVAILABLE"),
        status("FINISHED", guid="other"),
        status("FINISHED", size=(25 << 20) + 1),
    ],
)
async def test_unavailable_photo_never_starts_download(info: Object) -> None:
    api = Attachments([], statuses=[info])
    with pytest.raises(PhotonError):
        await media.photo(api, "a")
    assert api.downloads == 0


async def test_pending_photo_times_out_before_download(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    timeout = asyncio.timeout

    def expire(seconds: int) -> asyncio.Timeout:
        assert seconds == 30
        return timeout(0)

    monkeypatch.setattr(asyncio, "timeout", expire)
    api = Attachments([], statuses=[status("PENDING")])
    # TimeoutError is also an OSError. Only a pending transfer invites retry.
    with pytest.raises(PhotonError, match=r"(?i)pending|try again"):
        await media.photo(api, "a")
    assert api.downloads == 0


@pytest.mark.parametrize("source", [b"bad", b"\x00\x00\x00\x18ftypheic"])
async def test_photo_translates_decode_errors(source: bytes) -> None:
    api = Attachments(
        transfer([source], []), statuses=[status("FINISHED", len(source))]
    )
    with pytest.raises(PhotonError):
        await media.photo(api, "a")
    assert api.closed == 1
