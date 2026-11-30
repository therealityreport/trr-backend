"""Find direct assets advertised by an already same-post public document."""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from html.parser import HTMLParser
from itertools import islice
from typing import Any
from urllib.parse import urljoin, urlsplit
from xml.etree.ElementTree import Element, ParseError

from defusedxml import ElementTree
from defusedxml.common import DefusedXmlException

from trr_backend.socials.media_url_safety import (
    MediaUrlSafetyPolicy,
    UnsafeMediaUrlError,
    allowed_hosts_for_platform,
    validate_media_url,
)

_MAX_DOCUMENT_BYTES = 256 * 1024
_MAX_NODES = 2048
_MAX_ALTERNATIVES = 64
_MAX_BASE_URLS = 8
_MAX_URL_LENGTH = 8192
_URL_POLICY = MediaUrlSafetyPolicy(
    allowed_hosts_for_platform("instagram"),
    allow_test_hosts=False,
    resolve_dns=False,
)
_ROLES = {"image", "cover", "video", "audio", "subtitle"}
_SUFFIX_ROLES = {
    **dict.fromkeys((".jpg", ".jpeg", ".png", ".webp", ".gif", ".avif"), "image"),
    **dict.fromkeys((".mp4", ".mov", ".m4v", ".webm"), "video"),
    **dict.fromkeys((".m4a", ".aac", ".mp3", ".ogg", ".opus", ".wav"), "audio"),
    **dict.fromkeys((".vtt", ".srt", ".ttml"), "subtitle"),
}
_JSON_MEDIA = {
    **dict.fromkeys(("cover", "cover_url", "poster", "thumbnail", "thumbnail_url"), "cover"),
    **dict.fromkeys(("image", "images", "image_url", "image_versions2", "display_resources"), "image"),
    **dict.fromkeys(("video", "videos", "video_url", "video_versions"), "video"),
    **dict.fromkeys(("audio", "audio_url", "audio_versions"), "audio"),
    **dict.fromkeys(("subtitles", "captions", "subtitle_url", "captions_url", "video_subtitles_uri"), "subtitle"),
}


def _validated_url(value: Any, base: str = "") -> str | None:
    if not isinstance(value, str) or not value or len(value) > _MAX_URL_LENGTH:
        return None
    if re.search(r"[\x00-\x20\x7f\\]", value):
        return None
    try:
        candidate = urljoin(base, value)
        if not candidate or len(candidate) > _MAX_URL_LENGTH:
            return None
        parts = urlsplit(candidate)
        if parts.scheme != "https" or parts.port not in {None, 443} or parts.fragment:
            return None
        return validate_media_url(candidate, policy=_URL_POLICY)
    except (UnsafeMediaUrlError, ValueError):
        return None


def _media_role(hint: str) -> str | None:
    value = hint.partition(";")[0].lower()
    category = value.partition("/")[0]
    if category in {"text", "caption", "captions", "subtitles", "subtitle"} or value == "application/ttml+xml":
        return "subtitle"
    return category if category in _ROLES else None


def _candidate(
    value: Any,
    *,
    base: str = "",
    role: str = "",
    mime_type: str = "",
    language: str = "",
    variant_id: str = "",
) -> dict[str, str] | None:
    url = _validated_url(value, base)
    if url is None:
        return None
    path = urlsplit(url).path.lower()
    if not path or path.endswith(("/", ".mpd", ".m3u8", ".m4s")):
        return None
    suffix = "." + path.rpartition(".")[2]
    asset_role = _media_role(role) or _media_role(mime_type) or _SUFFIX_ROLES.get(suffix)
    if asset_role is None:
        return None
    attributes = {"mime_type": mime_type, "language": language, "variant_id": variant_id}
    return {"role": asset_role, "url": url, **{key: val for key, val in attributes.items() if 0 < len(val) <= 256}}


def _name(element: Element) -> str:
    return element.tag.rsplit("}", 1)[-1]


def _dash_bases(node: Element, bases: tuple[str, ...]) -> tuple[tuple[str, ...], bool]:
    children = [child for child in node if _name(child) == "BaseURL"]
    if not children:
        return bases, False
    urls = dict.fromkeys(
        url
        for child in children[:_MAX_BASE_URLS]
        for base in bases
        if (url := _validated_url((child.text or "").strip(), base))
    )
    return tuple(islice(urls, _MAX_BASE_URLS)), True


def _dash_tracks(document: str | bytes, base: str) -> Iterable[dict[str, str] | None]:
    try:
        root = ElementTree.fromstring(document, forbid_dtd=True, forbid_entities=True, forbid_external=True)
    except (ParseError, DefusedXmlException, LookupError, ValueError):
        return
    if _name(root) != "MPD" or sum(1 for _ in islice(root.iter(), _MAX_NODES + 1)) > _MAX_NODES:
        return

    def visit(
        node: Element,
        bases: tuple[str, ...],
        *,
        role: str = "",
        mime_type: str = "",
        language: str = "",
        segmented: bool = False,
        has_asset_base: bool = False,
    ) -> Iterable[dict[str, str] | None]:
        node_type = _name(node)
        mime_type = node.get("mimeType") or mime_type
        role = node.get("contentType") or role
        if node.get("codecs", "").lower().startswith(("wvtt", "stpp")):
            role = "subtitle"
        language = node.get("lang") or node.get("{http://www.w3.org/XML/1998/namespace}lang") or language
        segmented = segmented or any(_name(child) in {"SegmentTemplate", "SegmentList"} for child in node)
        bases, has_base = _dash_bases(node, bases)
        has_asset_base = has_asset_base or (has_base and node_type == "AdaptationSet")
        if node_type == "Representation":
            if (has_base or has_asset_base) and not segmented:
                for url in bases:
                    yield _candidate(
                        url,
                        role=role,
                        mime_type=mime_type,
                        language=language,
                        variant_id=node.get("id", ""),
                    )
            return
        child_type = {"MPD": "Period", "Period": "AdaptationSet", "AdaptationSet": "Representation"}[node_type]
        for child in node:
            if _name(child) == child_type:
                yield from visit(
                    child,
                    bases,
                    role=role,
                    mime_type=mime_type,
                    language=language,
                    segmented=segmented,
                    has_asset_base=has_asset_base,
                )

    yield from visit(root, (base,))


def _text(row: Mapping[str, Any], *keys: str) -> str:
    return next((value for key in keys if isinstance(value := row.get(key), str) and value), "")


def _json_tracks(document: Mapping[str, Any], base: str) -> Iterable[dict[str, str] | None]:
    # Visit only known media fields, with a finite budget for both decoded and supplied mappings.
    pending: list[tuple[object, str, int]] = [(document, "", 0)]
    for _ in range(_MAX_NODES):
        if not pending:
            break
        value, role, depth = pending.pop()
        if depth > 6:
            continue
        if isinstance(value, str):
            yield _candidate(value, base=base, role=role)
        elif isinstance(value, list):
            children = value[:_MAX_ALTERNATIVES]
            pending.extend((child, role, depth + 1) for child in reversed(children))
        elif isinstance(value, Mapping):
            mime_type = _text(value, "mime_type", "mimeType")
            if role or mime_type or _media_role(_text(value, "role", "kind", "type")):
                yield _candidate(
                    _text(value, "url", "src"),
                    base=base,
                    role=_text(value, "role", "kind", "type") or role,
                    mime_type=mime_type,
                    language=_text(value, "language", "lang", "srclang"),
                    variant_id=_text(value, "variant_id", "id"),
                )
            for field in ("tracks", "assets", "representations", "variants", "alternatives", "candidates"):
                if field in value:
                    pending.append((value[field], role, depth + 1))
            for field, asset_role in _JSON_MEDIA.items():
                if field in value:
                    pending.append((value[field], asset_role, depth + 1))


class _MediaDocument(HTMLParser):
    def __init__(self, base: str) -> None:
        super().__init__(convert_charrefs=True)
        self.base = base
        self.rows: list[dict[str, str] | None] = []
        self.media_role = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if len(self.rows) >= _MAX_NODES:
            return
        values = {key: value for key, value in attrs if value}
        if tag in {"video", "audio"}:
            self.media_role = tag
        if tag == "video":
            self.rows.append(_candidate(values.get("poster"), base=self.base, role="cover"))
        if tag in {"video", "audio", "img", "track", "source"}:
            role = {"img": "image", "track": "subtitle", "source": self.media_role}.get(tag, tag)
            self.rows.append(
                _candidate(
                    values.get("src"),
                    base=self.base,
                    role=role,
                    mime_type=values.get("type", ""),
                    language=values.get("srclang", ""),
                )
            )

    def handle_endtag(self, tag: str) -> None:
        if tag == self.media_role:
            self.media_role = ""


def parse_asset_manifest_tracks(
    document: str | bytes | Mapping[str, Any],
    *,
    base_url: str | None = None,
) -> list[dict[str, str]]:
    """Return direct asset alternatives. The downloader must still check DNS and redirects."""
    base = _validated_url(base_url) or ""
    rows: Iterable[dict[str, str] | None]
    if isinstance(document, Mapping):
        rows = _json_tracks(document, base)
    elif isinstance(document, (str, bytes)) and len(document) <= _MAX_DOCUMENT_BYTES:
        try:
            body = document.decode("utf-8-sig") if isinstance(document, bytes) else document.lstrip("\ufeff")
            if len(body.encode("utf-8")) > _MAX_DOCUMENT_BYTES:
                return []
            body = body.lstrip()
            if body.startswith("{"):
                decoded = json.loads(body)
                rows = _json_tracks(decoded, base)
            elif re.match(r"<(?:!doctype\s+html\b|html\b|video\b|audio\b|img\b|track\b|source\b)", body, re.I):
                parser = _MediaDocument(base)
                parser.feed(body)
                parser.close()
                rows = parser.rows
            elif body.startswith("<"):
                rows = _dash_tracks(body, base)
            else:
                return []
        except (ValueError, RecursionError):
            return []
    else:
        return []

    unique: dict[tuple[str, str, str, str], dict[str, str]] = {}
    for row in rows:
        if row is None:
            continue
        identity = (row["role"], row["url"], row.get("language", ""), row.get("variant_id", ""))
        unique.setdefault(identity, row)
        if len(unique) >= _MAX_ALTERNATIVES:
            break
    return list(unique.values())
