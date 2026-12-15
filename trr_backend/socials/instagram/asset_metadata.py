"""Read metadata from original, locally stored Instagram assets."""

from __future__ import annotations

import base64
import json
import math
import os
import selectors
import shutil
import stat
import subprocess
import time
import warnings
from collections.abc import Mapping
from pathlib import Path
from typing import Any, BinaryIO

from PIL import ExifTags, Image, ImageFile, IptcImagePlugin
from PIL.TiffImagePlugin import IFDRational

_MAX_ASSET_BYTES = 256 * 1024 * 1024
_MAX_IMAGE_BYTES = 24 * 1024 * 1024
_MAX_PROBE_BYTES = 2 * 1024 * 1024
_PROBE_TIMEOUT_SECONDS = 6
_IMAGE_FORMATS = ("AVIF", "GIF", "JPEG", "PNG", "TIFF", "WEBP")
_IMAGE_INFO_EXTRACTED = {"Raw profile type xmp", "XML:com.adobe.xmp", "exif", "photoshop", "xmp"}
_IFD_GROUPS = {ExifTags.IFD.Exif: "Exif", ExifTags.IFD.GPSInfo: "GPSInfo", ExifTags.IFD.Interop: "Interop"}
_XMP_KEYS = ("xmp", "XML:com.adobe.xmp", "Raw profile type xmp")


def _json_value(value: Any) -> Any:
    if isinstance(value, IFDRational):
        return {"numerator": value.numerator, "denominator": value.denominator}
    if isinstance(value, bytes):
        encoded = {"base64": base64.b64encode(value).decode("ascii")}
        try:
            decoded = value.decode("utf-8")
        except UnicodeDecodeError:
            return encoded
        if decoded.isprintable():
            encoded["text"] = decoded
        return encoded
    if isinstance(value, Mapping):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    return value if value is None or isinstance(value, (str, int, float, bool)) else str(value)


def _named_tags(tags: Mapping[int, Any], names: Mapping[int, str]) -> dict[str, Any]:
    return {names.get(key, f"0x{key:04x}"): _json_value(value) for key, value in tags.items()}


def _exif(image: Image.Image) -> dict[str, Any]:
    exif = image.getexif()
    groups = _named_tags({key: value for key, value in exif.items() if key not in _IFD_GROUPS}, ExifTags.TAGS)
    for ifd, name in _IFD_GROUPS.items():
        try:
            tags = exif.get_ifd(ifd)
        except (OSError, ValueError, SyntaxError, TypeError, OverflowError):
            continue
        if tags:
            names = ExifTags.GPSTAGS if ifd == ExifTags.IFD.GPSInfo else ExifTags.TAGS
            groups[name] = _named_tags({key: val for key, val in tags.items() if key not in _IFD_GROUPS}, names)
    return groups


def _read_image_metadata(image: ImageFile.ImageFile, size: int) -> dict[str, Any]:
    data = {
        "format": {
            "format_name": image.format,
            "size": size,
            "width": image.width,
            "height": image.height,
            "pixel_mode": image.mode,
        }
    }
    try:
        exif = _exif(image)
        if exif:
            data["exif"] = exif
    except (OSError, ValueError, SyntaxError, TypeError, OverflowError):
        pass
    try:
        iptc = IptcImagePlugin.getiptcinfo(image) or {}
        if iptc:
            data["iptc"] = {f"{record}:{dataset}": _json_value(value) for (record, dataset), value in iptc.items()}
            # Meta's FBMD is conventionally stored in the IPTC Special Instructions dataset.
            instructions = iptc.get((2, 40))
            values = instructions if isinstance(instructions, list) else [instructions]
            fbmd = [value for value in values if isinstance(value, bytes) and value.startswith(b"FBMD")]
            if fbmd:
                data["fbmd"] = _json_value(fbmd[0] if len(fbmd) == 1 else fbmd)
    except (OSError, ValueError, SyntaxError, TypeError, OverflowError):
        pass
    for key in _XMP_KEYS:
        if image.info.get(key):
            # Keep the packet exactly as found. It is never interpreted as XML here.
            data["xmp"] = _json_value(image.info[key])
            break
    info = {key: _json_value(value) for key, value in image.info.items() if key not in _IMAGE_INFO_EXTRACTED}
    if info:
        data["format"]["tags"] = info
    return data


def _image_metadata(source: BinaryIO, size: int) -> dict[str, Any]:
    if size > _MAX_IMAGE_BYTES:
        return {}
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", category=UserWarning, module=r"PIL\..*")
        warnings.simplefilter("error", Image.DecompressionBombWarning)
        try:
            with Image.open(source, formats=_IMAGE_FORMATS) as image:
                return _read_image_metadata(image, size)
        except (
            OSError,
            ValueError,
            SyntaxError,
            TypeError,
            OverflowError,
            Image.DecompressionBombWarning,
            Image.DecompressionBombError,
        ):
            return {}


def _demuxer(header: bytes) -> str | None:
    if header[4:8] in {b"ftyp", b"moov", b"mdat", b"free", b"wide", b"skip"}:
        return "mov"
    if header.startswith(b"\x1a\x45\xdf\xa3"):
        return "matroska"
    if header.startswith(b"RIFF") and header[8:12] == b"WAVE":
        return "wav"
    if header.startswith(b"OggS"):
        return "ogg"
    if header.startswith(b"fLaC"):
        return "flac"
    if len(header) >= 2 and header[0] == 0xFF and header[1] & 0xF6 == 0xF0:
        return "aac"
    if header.startswith(b"ID3") or (len(header) >= 2 and header[0] == 0xFF and header[1] & 0xE0 == 0xE0):
        return "mp3"
    return None


def _probe_output(command: list[str], descriptor: int) -> bytes:
    deadline = time.monotonic() + _PROBE_TIMEOUT_SECONDS
    output = bytearray()
    with (
        subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            pass_fds=(descriptor,),
        ) as process,
        selectors.DefaultSelector() as ready,
    ):
        try:
            if process.stdout is None:
                return b""
            ready.register(process.stdout, selectors.EVENT_READ)
            while len(output) <= _MAX_PROBE_BYTES:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not ready.select(remaining):
                    return b""
                chunk = os.read(process.stdout.fileno(), min(65536, _MAX_PROBE_BYTES + 1 - len(output)))
                if not chunk:
                    return bytes(output) if process.wait(timeout=max(0, deadline - time.monotonic())) == 0 else b""
                output.extend(chunk)
            return b""
        finally:
            if process.poll() is None:
                process.kill()


def _container_metadata(source: BinaryIO, demuxer: str) -> dict[str, Any]:
    executable = shutil.which("ffprobe")
    if not executable:
        return {}
    descriptor = source.fileno()
    # Seekable input is already open. The subprocess cannot open file paths, HTTP, or playlists.
    command = [
        executable,
        "-v",
        "error",
        "-max_alloc",
        "33554432",
        "-protocol_whitelist",
        "fd",
        "-format_whitelist",
        "matroska,webm" if demuxer == "matroska" else demuxer,
        "-probesize",
        "4194304",
        "-analyzeduration",
        "2000000",
        "-max_streams",
        "64",
        "-threads",
        "1",
        "-f",
        demuxer,
    ]
    if demuxer == "mov":
        command.extend(("-enable_drefs", "0", "-use_absolute_path", "0", "-export_all", "1", "-export_xmp", "1"))
    output_args = ["-show_format", "-show_streams", "-show_chapters", "-of", "json"]
    try:
        raw = _probe_output([*command, "-fd", str(descriptor), "-i", "fd:", *output_args], descriptor)
        if not raw:
            # Older ffprobe packages accept an inherited descriptor via their pipe protocol.
            source.seek(0)
            command[command.index("fd")] = "pipe"
            raw = _probe_output([*command, "-i", f"pipe:{descriptor}", *output_args], descriptor)
        parsed = json.loads(raw) if raw else {}
    except (OSError, ValueError, RecursionError, subprocess.SubprocessError):
        return {}
    if not isinstance(parsed, dict):
        return {}
    # ffprobe reports the input descriptor as a filename. It is not metadata from the asset.
    if isinstance(parsed.get("format"), dict):
        parsed["format"].pop("filename", None)
        tags = parsed["format"].get("tags") or {}
        if xmp := tags.get("xmp"):
            parsed["xmp"] = xmp
    return parsed


def probe_asset_metadata(path: str | Path) -> dict[str, Any]:
    """Read recognized metadata from a local regular file without modifying its bytes."""
    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        try:
            file_stat = os.fstat(descriptor)
            if not stat.S_ISREG(file_stat.st_mode) or not 0 < file_stat.st_size <= _MAX_ASSET_BYTES:
                return {}
            # The inherited descriptor must be rewound, so avoid a Python read-ahead buffer.
            with os.fdopen(descriptor, "rb", buffering=0, closefd=False) as source:
                header = source.read(32)
                source.seek(0)
                is_avif = header[4:8] == b"ftyp" and header[8:12] in {b"avif", b"avis"}
                demuxer = _demuxer(header)
                if not demuxer or is_avif:
                    return _image_metadata(source, file_stat.st_size)
                return _container_metadata(source, demuxer)
        finally:
            os.close(descriptor)
    except (OSError, ValueError):
        return {}
