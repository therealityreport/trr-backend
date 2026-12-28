"""Optional offline Scrapling parsers for already captured public content."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

_MAX_INPUT = 8 * 1024 * 1024


def _launcher() -> Path | None:
    configured = os.getenv("SCRAPLING_EXTRACTOR")
    path = (
        Path(configured)
        if configured is not None
        else Path.home() / ".agents/plugins/plugins/scrapling/scripts/extract.sh"
    )
    return path if path.is_absolute() and path.is_file() and os.access(path, os.X_OK) else None


def has_extractor() -> bool:
    return _launcher() is not None


def _portable_feed(payload: bytes, limit: int) -> list[dict[str, Any]]:
    """Read bytes only. A string argument to feedparser can trigger a network request."""
    from io import BytesIO

    try:
        import feedparser
    except ImportError:
        return []
    feed = feedparser.parse(BytesIO(payload), resolve_relative_uris=False)
    if feed.bozo or not feed.version.startswith("atom") or len(feed.entries) > limit:
        return []
    records = []
    for entry in feed.entries:
        source = entry.get("source") or {}
        records.append(
            {
                "url": entry.get("link"),
                "title": entry.get("title"),
                "published": entry.get("published"),
                "updated": entry.get("updated"),
                "publisher_name": source.get("title"),
                "publisher_url": source.get("href"),
            }
        )
    return records


def extract_records(mode: str, payload: str, *, url: str, limit: int = 100) -> list[dict[str, Any]]:
    """Return complete records only. An unavailable parser leaves native results intact."""
    if not payload or len(payload) > _MAX_INPUT or not 1 <= limit <= 500:
        return []
    try:
        source = urlsplit(url)
        if source.scheme != "https" or not source.hostname or source.username is not None:
            return []
        body = payload.encode("utf-8")
        if len(body) > _MAX_INPUT:
            return []
        launcher = _launcher()
        if launcher is None:
            return _portable_feed(body, limit) if mode == "feed" else []
        result = subprocess.run(
            [str(launcher), mode, "--url", source._replace(query="", fragment="").geturl(), "--limit", str(limit)],
            input=body,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env={"HOME": str(Path.home()), "PATH": "/usr/bin:/bin"},
            timeout=15,
            check=True,
        )
        data = json.loads(result.stdout)
    except (OSError, ValueError, subprocess.SubprocessError, RecursionError, RuntimeError):
        return []
    if (
        not isinstance(data, dict)
        or data.get("status") != "ok"
        or data.get("mode") != mode
        or data.get("output_limited")
    ):
        return []
    records = data.get("records")
    if not isinstance(records, list) or len(records) > limit or not all(isinstance(row, dict) for row in records):
        return []
    return records
