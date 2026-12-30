"""Bounded primary and companion transfers. JPEG previews omit metadata."""

import asyncio
import base64
import binascii
import io
from contextlib import aclosing, suppress
from dataclasses import dataclass, field

lazy from PIL import Image, ImageCms, ImageOps
lazy from pillow_heif import HeifImageFile

from photon_mcp.errors import PhotonError
from photon_mcp.protocol import Object
from photon_mcp.transport import Transport

MAX_DOWNLOAD = 25 << 20
# Albedo accepts 4 MiB for the complete result, including base64 and JSON.
MAX_PREVIEW = (3 << 20) - (64 << 10)
MAX_PIXELS = 80_000_000
_PENDING = {"TRANSFER_STATE_PENDING", "TRANSFER_STATE_TRANSFERRING"}


def unbase64(data: str) -> bytes:
    if len(data) > 4 * ((MAX_DOWNLOAD + 2) // 3):
        raise PhotonError("Attachment exceeds 25 MiB")
    try:
        content = base64.b64decode(data, validate=True)
    except ValueError, binascii.Error:
        raise PhotonError("Invalid base64 attachment") from None
    if not content or len(content) > MAX_DOWNLOAD:
        raise PhotonError("Expected a nonempty attachment up to 25 MiB")
    return content


def _size(info: object) -> int:
    match info:
        case {"totalBytes": str(raw)} if raw.isdecimal() and len(raw) <= 20:
            size = int(raw)
        case _:
            raise PhotonError("Invalid attachment metadata")
    if size > MAX_DOWNLOAD:
        raise PhotonError("Attachment exceeds 25 MiB")
    return size


@dataclass(slots=True)
class Download:
    guid: str
    header: Object = field(default_factory=dict)
    primary: bytearray = field(default_factory=bytearray)
    companion: bytearray = field(default_factory=bytearray)

    def consume(self, frame: Object, *, primary_only: bool) -> bool:
        match frame:
            case {
                "header": {"attachment": {"guid": str(guid)} as info} as header
            } if not self.header:
                if guid != self.guid:
                    raise PhotonError("Unexpected Photon attachment")
                _size(info)
                self.header = dict(header)
            case {"primaryChunk": str(data)} if (
                self.header and not self.companion
            ):
                self._extend(self.primary, data)
            case {"companionChunk": _} if primary_only and self.primary:
                # Some servers omit companion metadata. Validate the primary
                # in verify() without reading the motion track.
                return False
            case {"companionChunk": str(data)} if self.primary:
                if "companion" not in self.header:
                    raise PhotonError("Missing Photon companion metadata")
                self._extend(self.companion, data)
            case _:
                raise PhotonError("Unexpected Photon attachment frame")
        return True

    def _extend(self, target: bytearray, data: str) -> None:
        block = unbase64(data)
        if len(self.primary) + len(self.companion) + len(block) > MAX_DOWNLOAD:
            raise PhotonError("Attachment exceeds 25 MiB")
        target.extend(block)

    def verify(self, *, primary_only: bool) -> None:
        if not self.primary or len(self.primary) != _size(
            self.header.get("attachment")
        ):
            raise PhotonError("Incomplete Photon attachment")
        if (
            not primary_only
            and "companion" in self.header
            and len(self.companion) != _size(self.header["companion"])
        ):
            raise PhotonError("Incomplete Photon companion")


async def download(
    api: Transport, guid: str, *, primary_only: bool = False
) -> Download:
    result = Download(guid)
    stream = api.stream("DownloadAttachment", {"attachmentGuid": guid})
    async with aclosing(stream):
        async for frame in stream:
            if not result.consume(frame, primary_only=primary_only):
                break
    result.verify(primary_only=primary_only)
    return result


class AttachmentPages:
    """Keep one in-progress transfer so paging needs only one Photon RPC."""

    def __init__(self, *, idle_seconds: float = 60) -> None:
        self._idle = idle_seconds
        self._pending: Download | None = None
        self._expiry: asyncio.TimerHandle | None = None

    def clear(self) -> None:
        self._pending = None
        if self._expiry:
            self._expiry.cancel()
            self._expiry = None

    async def read(
        self,
        api: Transport,
        guid: str,
        *,
        primary: bool,
        offset: int,
        limit: int,
    ) -> Object:
        result = self._pending
        if (
            offset == 0
            or result is None
            or result.guid != guid
            or (not primary and not result.companion)
        ):
            self.clear()
            result = await download(api, guid, primary_only=primary)
        data = result.primary if primary else result.companion
        if offset >= len(data):
            raise PhotonError("No attachment data at this offset")
        self.clear()
        end = offset + limit
        if end < len(data):
            self._pending = result
            loop = asyncio.get_running_loop()
            self._expiry = loop.call_later(self._idle, self.clear)
        return {
            "header": result.header,
            "data": base64.b64encode(data[offset:end]).decode(),
            "next_offset": end if end < len(data) else None,
        }


async def _wait_for_transfer(api: Transport, guid: str) -> None:
    while True:
        result = await api.unary("GetAttachmentInfo", {"attachmentGuid": guid})
        match result:
            case {
                "attachment": {
                    "guid": str(found),
                    "transferState": state,
                } as info
            } if found == guid:
                if state == "TRANSFER_STATE_FINISHED":
                    _size(info)
                    return
                if state in _PENDING:
                    await asyncio.sleep(0.5)
                    continue
        raise PhotonError("Photo transfer failed or is unavailable")


def _open_image(data: bytes) -> Image.Image:
    source = io.BytesIO(data)
    if data[4:8] == b"ftyp" and data[8:12] not in {b"avif", b"avis"}:
        return HeifImageFile(source)
    return Image.open(source)


def jpeg(data: bytes) -> bytes:
    """Apply camera orientation, fit 2,000 pixels and flatten transparency."""
    with _open_image(data) as image:
        if image.width * image.height > MAX_PIXELS:
            raise PhotonError("Photo exceeds the pixel limit")
        image.thumbnail((2000, 2000))
        oriented = ImageOps.exif_transpose(image)
        if oriented.has_transparency_data:
            rgba = oriented.convert("RGBA")
            rgb = Image.new("RGB", rgba.size, "white")
            rgb.paste(rgba, mask=rgba.getchannel("A"))
        else:
            rgb = oriented.convert("RGB")
        if profile := oriented.info.get("icc_profile"):
            # Preserve the appearance of Display P3 photos without passing
            # camera metadata through. An invalid profile can be ignored.
            with suppress(ImageCms.PyCMSError, OSError):
                ImageCms.profileToProfile(
                    rgb,
                    ImageCms.ImageCmsProfile(io.BytesIO(profile)),
                    ImageCms.createProfile("sRGB"),
                    inPlace=True,
                )
        rgb.info.clear()
        for quality in (85, 75, 65):
            result = io.BytesIO()
            rgb.save(result, "JPEG", quality=quality)
            if result.tell() <= MAX_PREVIEW:
                return result.getvalue()
        raise PhotonError("JPEG preview exceeds the tool result limit")


async def photo(api: Transport, guid: str) -> bytes:
    try:
        async with asyncio.timeout(30):
            await _wait_for_transfer(api, guid)
        result = await download(api, guid, primary_only=True)
        return await asyncio.to_thread(jpeg, result.primary.take_bytes())
    except TimeoutError:
        raise PhotonError(
            "Photo transfer is still pending. Try again."
        ) from None
    except (
        OSError,
        ValueError,
        SyntaxError,
        Image.DecompressionBombError,
        Image.DecompressionBombWarning,
    ):
        raise PhotonError(
            "Cannot decode photo. Request JPEG or PNG."
        ) from None
