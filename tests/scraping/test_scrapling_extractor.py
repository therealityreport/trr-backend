from __future__ import annotations

import json
import subprocess
import sys
from unittest.mock import Mock

import pytest
from bs4 import BeautifulSoup

from trr_backend.scraping import bravo_parser, google_news_parser, scrapling_extractor

_URL = "https://www.bravotv.com/the-valley"
_ATOM = """<feed xmlns="http://www.w3.org/2005/Atom"><entry>
<title>Episode</title><updated>2026-12-26T09:30:00-05:00</updated>
<link rel="alternate" href="https://www.youtube.com/watch?v=abc"/>
</entry></feed>"""


def test_atom_keeps_news_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    records = [
        {"url": "javascript:bad"},
        {"title": "Episode", "url": "https://www.youtube.com/watch?v=abc", "updated": "2026-12-26T09:30:00-05:00"},
    ]
    extract = Mock(return_value=records)
    monkeypatch.setattr(google_news_parser, "extract_records", extract)
    [item] = google_news_parser.parse_rss_items(_ATOM, feed_url=_URL)
    extract.assert_called_once_with("feed", _ATOM, url=_URL, limit=500)
    assert item["feed_rank"] == 1
    assert item["publisher_domain"] == "youtube.com"
    assert item["published_at"] == "2026-12-26T14:30:00Z"
    assert item["article_url"] == "https://www.youtube.com/watch?v=abc"
    assert item["headline"] == "Episode"
    assert item["publisher_name"] is None
    google_news_parser.parse_rss_items("<rss><channel/></rss>")
    assert extract.call_count == 1


def test_portable_atom_without_plugin(monkeypatch: pytest.MonkeyPatch) -> None:
    pytest.importorskip("feedparser")
    monkeypatch.setenv("SCRAPLING_EXTRACTOR", "")
    [item] = google_news_parser.parse_rss_items(_ATOM)
    assert item["article_url"] == "https://www.youtube.com/watch?v=abc"
    assert item["published_at"] == "2026-12-26T14:30:00Z"


@pytest.mark.parametrize("portable", [False, True])
def test_bravo_fills_only_missing_show_fields(monkeypatch: pytest.MonkeyPatch, portable: bool) -> None:
    data = {
        "@graph": [
            {"@type": "TVSeries", "url": "/unrelated", "name": "Wrong series"},
            {"@type": "TVSeries", "name": "Schema name", "description": "Show details", "image": {"url": "/show.jpg"}},
        ]
    }
    html = f'<h1>Native title</h1><form></form><script type="application/ld+json">{json.dumps(data)}</script>'
    fetched = bravo_parser.BravoFetchResult(url=_URL, html=html, soup=BeautifulSoup(html, "html.parser"))
    monkeypatch.setattr(bravo_parser, "_fetch_html", lambda url: fetched)
    monkeypatch.setattr(bravo_parser, "has_extractor", lambda: not portable)
    extract = Mock(return_value=[{"syntax": "json-ld", "data": data}])
    monkeypatch.setattr(bravo_parser, "extract_records", extract)
    result = bravo_parser.parse_show_page(_URL)
    assert result["title"] == "Native title"
    assert result["description"] == "Show details"
    assert result["image_candidates"][0]["url"] == "https://www.bravotv.com/show.jpg"
    if portable:
        extract.assert_not_called()
    else:
        assert "<form" not in extract.call_args.args[1]


def test_portable_person_keeps_hero_and_rejects_non_http(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SCRAPLING_EXTRACTOR", "")
    html = """<meta property="og:image" content="/hero.jpg">
    <script type="application/ld+json">{"@type":"Person","name":"Person name","description":"Bio",
    "image":"javascript:bad"}</script>"""
    soup = BeautifulSoup(html, "html.parser")
    fetched = bravo_parser.BravoFetchResult(url=_URL, html=html, soup=soup)
    monkeypatch.setattr(bravo_parser, "_fetch_html", lambda url: fetched)
    result = bravo_parser.parse_person_page(_URL, include_related_content=False)
    assert (result["name"], result["bio"], result["hero_image_url"]) == (
        "Person name",
        "Bio",
        "https://www.bravotv.com/hero.jpg",
    )
    assert soup.meta is not None
    soup.meta.decompose()
    assert bravo_parser._extract_page_featured_image(soup, _URL) is None


def test_offline_launcher_limits_and_failures(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SCRAPLING_EXTRACTOR", sys.executable)
    command = Mock(side_effect=subprocess.TimeoutExpired("extract", 15))
    monkeypatch.setattr(subprocess, "run", command)
    assert scrapling_extractor.extract_records("metadata", "é" * 4_200_000, url=_URL) == []
    assert scrapling_extractor.extract_records("metadata", "body", url="https://user@host/") == []
    command.assert_not_called()
    assert scrapling_extractor.extract_records("metadata", "body", url=_URL + "?q=test") == []
    assert command.call_args.kwargs["input"] == b"body"
    assert command.call_args.kwargs["timeout"] == 15
    assert command.call_args.args[0][3] == _URL
    command.side_effect = None
    for response in [b"invalid", b'{"mode":"metadata","status":"partial","records":[{}]}', b"[]"]:
        command.return_value = subprocess.CompletedProcess([], 0, response)
        assert scrapling_extractor.extract_records("metadata", "body", url=_URL) == []
