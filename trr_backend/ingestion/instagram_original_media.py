"""Post-scoped original media selection and private file records."""

from __future__ import annotations

import hashlib
import re
import tempfile
from collections.abc import Mapping

from trr_backend.socials.instagram.asset_manifest_tracks import parse_asset_manifest_tracks
from trr_backend.socials.instagram.asset_metadata import probe_asset_metadata

DOCUMENT_LIMIT = 256 * 1024


def merge_file_records(previous: Mapping, current: Mapping) -> dict:
    """Keep role and track associations when identical bytes appear again."""
    result = {**previous, **current}
    for key in ("roles", "sources"):
        values = list(previous.get(key) or [])
        for value in current.get(key) or []:
            if value not in values:
                values.append(value)
        if values:
            result[key] = values
    return result


def auxiliary_content_valid(role: str, body: bytes, mime: str) -> bool:
    prefix = body[:4096].lstrip(b"\xef\xbb\xbf \t\r\n")
    if role == "manifest":
        return len(body) <= DOCUMENT_LIMIT and (
            b"<MPD" in prefix or prefix.startswith(b"{") and mime in {"application/json", "text/json"}
        )
    if role == "subtitle":
        return len(body) <= 2 * 1024 * 1024 and bool(
            prefix.startswith(b"WEBVTT")
            or re.match(rb"(?:[0-9]+\s+)?[0-9]{2}:[0-9]{2}:[0-9]{2}[,.]", prefix)
            or (b"<tt " in prefix and (mime.endswith("xml") or mime == "application/octet-stream"))
        )
    if role == "audio":
        return (
            body[4:8] == b"ftyp"
            or body.startswith((b"OggS", b"ID3", b"fLaC"))
            or body.startswith(b"RIFF")
            and body[8:12] == b"WAVE"
            or len(body) > 2
            and body[0] == 255
            and body[1] & 0xE0 == 0xE0
        )
    return False


class OriginalFiles:
    def __init__(self, previous: Mapping):
        self.previous = previous
        self.records: dict[str, dict] = {}

    def record(self, data: bytes, digest: str, role: str) -> dict:
        if digest not in self.records:
            previous = self.previous.get(digest) or {}
            if previous.get("probe_version") == 1 and previous.get("tags"):
                tags = previous.get("tags", {})
            elif role == "subtitle":
                tags = _subtitle_metadata(data)
            else:
                with tempfile.NamedTemporaryFile() as local:
                    local.write(data)
                    local.flush()
                    tags = probe_asset_metadata(local.name)
            self.records[digest] = {
                "probe_version": 1,
                "probe_status": "decoded" if tags else "no_decoded_tags",
                "tags": tags,
                "roles": [],
                "bytes": len(data),
            }
        record = self.records[digest]
        if role not in record["roles"]:
            record["roles"].append(role)
        return record

    def document(self, body: bytes, url: str | None = None) -> list[dict]:
        digest = hashlib.sha256(body).hexdigest()
        tracks = parse_asset_manifest_tracks(body, base_url=url)
        self.records[digest] = {
            "roles": ["manifest"],
            "bytes": len(body),
            "tracks": tracks,
            "document_text": body.decode("utf-8-sig", errors="replace"),
        }
        return tracks


def _subtitle_metadata(body: bytes) -> dict:
    """Read the format and any WebVTT header tags without putting dialogue into metadata."""
    text = body.decode("utf-8-sig", errors="replace").strip()
    if text.startswith("WEBVTT"):
        lines = text.splitlines()
        tags = {}
        for line in lines[1:]:
            if not line.strip():
                break
            key, separator, value = line.partition(":")
            if separator:
                tags[key.strip()] = value.strip()
        return {"format": {"name": "webvtt", "header": lines[0], "tags": tags}}
    if text.startswith("<"):
        return {"format": {"name": "ttml"}}
    return {"format": {"name": "subrip"}}


def select_auxiliary(assets: list[dict]) -> list[dict]:
    """Select one cover per slide and distinct supplied audio/subtitle tracks in source order."""
    covers: dict[int | None, dict] = {}
    tracks = {}
    for item in assets:
        role, url = item.get("role"), item.get("url")
        if not isinstance(url, str):
            continue
        if role == "cover":
            slide = item.get("slide_index")
            area = (item.get("width") or 0) * (item.get("height") or 0)
            previous = covers.get(slide)
            if previous is None or area > (previous.get("width") or 0) * (previous.get("height") or 0):
                covers[slide] = item
        elif role in {"audio", "subtitle"}:
            tracks.setdefault((role, url, item.get("language"), item.get("slide_index")), item)
    return [*covers.values(), *tracks.values()]
