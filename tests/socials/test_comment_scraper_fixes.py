from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from urllib.parse import parse_qs, urlparse

import pytest
import requests

import trr_backend.socials.tiktok.scraper as tiktok_scraper_module
from trr_backend.socials import social_season_analytics_impl as social_repo
from trr_backend.socials.facebook.scraper import FacebookScrapeConfig, FacebookScraper
from trr_backend.socials.instagram.post_details import metric_observations
from trr_backend.socials.instagram.post_normalizer import normalize_instagram_post
from trr_backend.socials.instagram.scraper import InstagramScraper
from trr_backend.socials.instagram.scraper import ScrapeConfig as InstagramScrapeConfig
from trr_backend.socials.threads.scraper import ThreadsScraper
from trr_backend.socials.tiktok.scraper import TikTokScrapeConfig, TikTokScraper
from trr_backend.socials.twitter.scraper import Tweet, TwitterScrapeConfig, TwitterScraper, mirror_tweet_media
from trr_backend.socials.youtube.scraper import YouTubeScrapeConfig, YouTubeScraper, YouTubeVideo


@dataclass
class _FakeResponse:
    status_code: int
    payload: dict
    headers: dict[str, str] | None = None
    text: str = ""
    content: bytes = b"{}"

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error", response=self)

    def json(self) -> dict:
        return self.payload


@dataclass
class _FakeInvalidJsonResponse:
    status_code: int
    headers: dict[str, str] | None = None
    text: str = ""
    content: bytes = b""

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code} error", response=self)

    def json(self) -> dict:
        raise ValueError("empty body")


class _SavepointCursor:
    def __init__(self, conn: _SavepointConn) -> None:
        self._conn = conn

    def __enter__(self) -> _SavepointCursor:
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, sql: str) -> None:
        self._conn.statements.append(" ".join(sql.split()))


class _SavepointConn:
    def __init__(self) -> None:
        self.statements: list[str] = []

    def cursor(self) -> _SavepointCursor:
        return _SavepointCursor(self)


def test_best_effort_db_savepoint_rolls_back_optional_failure() -> None:
    conn = _SavepointConn()

    def _boom() -> None:
        raise RuntimeError("optional reconcile failed")

    ok = social_repo._run_best_effort_db_step_in_savepoint(  # noqa: SLF001
        conn=conn,
        savepoint_name="instagram_comment_reconcile",
        operation=_boom,
        log_message="expected optional failure",
    )

    assert ok is False
    assert conn.statements == [
        "SAVEPOINT sp_instagram_comment_reconcile",
        "ROLLBACK TO SAVEPOINT sp_instagram_comment_reconcile",
        "RELEASE SAVEPOINT sp_instagram_comment_reconcile",
    ]


def test_tiktok_fetch_comments_adds_required_aid_param(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()
    captured_params: dict[str, int] = {}
    captured_timeout: object | None = None
    monkeypatch.setenv("SOCIAL_TIKTOK_ENABLE_DIRECT_COMMENT_API_EXPERIMENT", "1")

    def _fake_get(url: str, params: dict | None = None, **_: object) -> _FakeResponse:
        nonlocal captured_params, captured_timeout
        captured_params = dict(params or {})
        captured_timeout = _.get("timeout")
        return _FakeResponse(
            status_code=200,
            payload={
                "status_code": 0,
                "comments": [
                    {
                        "cid": "c1",
                        "text": "hello",
                        "user": {"unique_id": "tester", "uid": "u1"},
                        "create_time": 1735689600,
                        "digg_count": 5,
                        "reply_comment_total": 0,
                    }
                ],
                "has_more": 0,
                "cursor": 0,
            },
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    comments = scraper.fetch_comments("123", username="acct", fetch_replies=False, delay=0)
    assert len(comments) == 1
    assert captured_params["aid"] == 1988
    assert captured_timeout == scraper.REQUEST_TIMEOUT_SECONDS


def test_tiktok_fetch_comments_sets_failure_reason_for_nonzero_status(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()
    monkeypatch.setenv("SOCIAL_TIKTOK_ENABLE_DIRECT_COMMENT_API_EXPERIMENT", "1")

    def _fake_get(url: str, params: dict | None = None, **_: object) -> _FakeResponse:
        return _FakeResponse(status_code=200, payload={"status_code": 5, "status_msg": "blocked"})

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    comments = scraper.fetch_comments("123", username="acct", fetch_replies=False, delay=0)
    assert comments == []
    assert scraper._last_api_fail_reason == "comment_status_5"


def test_tiktok_fetch_user_detail_applies_request_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()
    captured_timeout: object | None = None

    def _fake_get(url: str, params: dict | None = None, **kwargs: object) -> _FakeResponse:
        nonlocal captured_timeout
        captured_timeout = kwargs.get("timeout")
        return _FakeResponse(
            status_code=200,
            payload={"userInfo": {"user": {"secUid": "sec-1", "nickname": "Bravo"}}},
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    payload = scraper.fetch_user_detail("bravotv", delay=0)
    assert payload is not None
    assert captured_timeout == scraper.REQUEST_TIMEOUT_SECONDS


def test_tiktok_fetch_user_detail_records_empty_body_response_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()

    def _fake_get(url: str, params: dict | None = None, **kwargs: object) -> _FakeInvalidJsonResponse:
        return _FakeInvalidJsonResponse(
            status_code=200,
            headers={
                "content-type": "application/json",
                "content-length": "0",
                "x-tt-logid": "detail-logid",
            },
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    payload = scraper.fetch_user_detail("bravotv", delay=0)

    assert payload is None
    assert scraper._last_api_fail_reason == "non_json_response"
    assert scraper.last_retrieval_meta["endpoint_responses"]["fetch_user_detail"] == {
        "endpoint": "fetch_user_detail",
        "failure_reason": "non_json_response",
        "http_status": 200,
        "content_type": "application/json",
        "content_length": 0,
        "request_id": "detail-logid",
    }


def test_tiktok_fetch_posts_records_empty_body_response_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()

    def _fake_get(url: str, params: dict | None = None, **kwargs: object) -> _FakeInvalidJsonResponse:
        return _FakeInvalidJsonResponse(
            status_code=200,
            headers={
                "content-type": "application/json",
                "content-length": "0",
                "x-tt-logid": "posts-logid",
            },
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    payload = scraper.fetch_posts("bravotv", "sec-1", 0, delay=0)

    assert payload is None
    assert scraper._last_api_fail_reason == "non_json_response"
    assert scraper.last_retrieval_meta["endpoint_responses"]["fetch_posts"] == {
        "endpoint": "fetch_posts",
        "failure_reason": "non_json_response",
        "http_status": 200,
        "content_type": "application/json",
        "content_length": 0,
        "request_id": "posts-logid",
    }


def test_tiktok_fetch_posts_records_success_response_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()

    def _fake_get(url: str, params: dict | None = None, **kwargs: object) -> _FakeResponse:
        return _FakeResponse(
            status_code=200,
            payload={"itemList": [], "hasMore": False, "cursor": 0},
            headers={
                "content-type": "application/json",
                "content-length": "0",
                "x-tt-logid": "posts-logid",
            },
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    payload = scraper.fetch_posts("bravotv", "sec-1", cursor=0, delay=0)

    assert payload == {"itemList": [], "hasMore": False, "cursor": 0}
    assert scraper.last_retrieval_meta["endpoint_responses"]["fetch_posts"] == {
        "endpoint": "fetch_posts",
        "http_status": 200,
        "content_type": "application/json",
        "content_length": 0,
        "request_id": "posts-logid",
    }


def test_tiktok_fetch_profile_html_uses_http_client_and_records_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()

    def _fake_get(url: str, **_: object) -> _FakeResponse:
        assert url == "https://www.tiktok.com/@bravotv"
        return _FakeResponse(
            status_code=200,
            payload={},
            headers={"content-type": "text/html", "x-tt-logid": "html-logid"},
            text=(
                '<script id="__UNIVERSAL_DATA_FOR_REHYDRATION__">'
                '{"__DEFAULT_SCOPE__":{"webapp.user-detail":{"userInfo":{"user":{"secUid":"sec-1"}}}}}'
                "</script>"
            ),
            content=b"<html></html>",
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    payload = scraper._fetch_profile_html("bravotv", delay=0)  # noqa: SLF001

    assert payload == {"__DEFAULT_SCOPE__": {"webapp.user-detail": {"userInfo": {"user": {"secUid": "sec-1"}}}}}
    assert scraper.last_retrieval_meta["endpoint_responses"]["profile_html"] == {
        "endpoint": "profile_html",
        "http_status": 200,
        "content_type": "text/html",
        "content_length": len(b"<html></html>"),
        "request_id": "html-logid",
    }


def test_tiktok_fetch_comment_replies_uses_http_client_and_records_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TikTokScraper()
    monkeypatch.setenv("SOCIAL_TIKTOK_ENABLE_DIRECT_COMMENT_API_EXPERIMENT", "1")

    def _fake_get(url: str, params: dict | None = None, **_: object) -> _FakeResponse:
        assert params is not None
        assert params["aid"] == 1988
        return _FakeResponse(
            status_code=200,
            payload={"status_code": 0, "comments": [], "has_more": 0, "cursor": 0},
            headers={"content-type": "application/json", "x-tt-logid": "reply-logid"},
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    replies = scraper._fetch_comment_replies("123", "comment-1", "https://www.tiktok.com/@acct/video/123", delay=0)  # noqa: SLF001

    assert replies == []
    assert scraper.last_retrieval_meta["endpoint_responses"]["fetch_comment_replies"] == {
        "endpoint": "fetch_comment_replies",
        "http_status": 200,
        "content_type": "application/json",
        "content_length": len(b"{}"),
        "request_id": "reply-logid",
    }


def test_tiktok_fetch_oembed_thumbnail_uses_http_client_and_records_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()

    def _fake_get(url: str, params: dict | None = None, **_: object) -> _FakeResponse:
        assert url == "https://www.tiktok.com/oembed"
        assert params == {"url": "https://www.tiktok.com/@acct/video/123"}
        return _FakeResponse(
            status_code=200,
            payload={"thumbnail_url": "https://cdn.example/thumb.jpg"},
            headers={"content-type": "application/json", "x-tt-logid": "oembed-logid"},
        )

    monkeypatch.setattr(scraper._http_client, "get", _fake_get)

    thumbnail_url = scraper._fetch_oembed_thumbnail("https://www.tiktok.com/@acct/video/123")  # noqa: SLF001

    assert thumbnail_url == "https://cdn.example/thumb.jpg"
    assert scraper.last_retrieval_meta["endpoint_responses"]["fetch_oembed_thumbnail"] == {
        "endpoint": "fetch_oembed_thumbnail",
        "http_status": 200,
        "content_type": "application/json",
        "content_length": len(b"{}"),
        "request_id": "oembed-logid",
    }


def test_tiktok_parse_ytdlp_metadata_extracts_author_avatar() -> None:
    scraper = TikTokScraper()
    config = TikTokScrapeConfig(username="bravotv")
    post = scraper._parse_ytdlp_metadata(  # noqa: SLF001
        {
            "id": "tt-1",
            "timestamp": 1735689600,
            "description": "RHOSLC clip",
            "uploader": "bravotv",
            "uploader_avatar": "https://images.test/tiktok-avatar.jpg",
        },
        config,
    )
    assert post.user_avatar_url == "https://images.test/tiktok-avatar.jpg"


def test_youtube_parses_comment_view_model_schema() -> None:
    scraper = YouTubeScraper()
    entity_index = {
        "c1": {
            "properties": {
                "commentId": "c1",
                "content": {"content": "can confirm"},
                "publishedTime": "2 days ago",
            },
            "author": {"displayName": "@YouTube", "channelId": "chan-1"},
            "toolbar": {"likeCountNotliked": "1.2K", "replyCount": "34"},
        }
    }
    item = {
        "commentThreadRenderer": {
            "commentViewModel": {"commentViewModel": {"commentId": "c1"}},
        }
    }

    parsed = scraper._parse_comment_thread(  # noqa: SLF001
        item,
        "vid-1",
        "https://youtube.test/watch?v=vid-1",
        fetch_replies=False,
        delay=0,
        entity_index=entity_index,
    )
    assert parsed is not None
    assert parsed.comment_id == "c1"
    assert parsed.text == "can confirm"
    assert parsed.author == "@YouTube"
    assert parsed.likes == 1200
    assert parsed.reply_count == 34


def test_youtube_fetch_channel_videos_applies_request_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = YouTubeScraper()
    captured: dict[str, object] = {}

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        captured["url"] = url
        captured["timeout"] = kwargs.get("timeout")
        return _FakeResponse(
            status_code=200,
            payload={},
            text='var ytInitialData = {"contents":{}};',
        )

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)

    result = scraper.fetch_channel_videos("bravo", delay=0)
    assert result == {"contents": {}}
    assert captured["timeout"] == scraper.REQUEST_TIMEOUT_SECONDS


def test_youtube_parse_video_renderer_marks_shorts_and_canonical_url() -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(channel_handle="bravo", keywords=[])
    renderer = {
        "videoId": "short12345",
        "title": {"runs": [{"text": "RHOSLC short"}]},
        "navigationEndpoint": {"commandMetadata": {"webCommandMetadata": {"url": "/shorts/short12345"}}},
        "ownerText": {
            "runs": [
                {
                    "text": "@Bravo",
                    "navigationEndpoint": {"browseEndpoint": {"canonicalBaseUrl": "/@Bravo"}},
                }
            ]
        },
    }

    parsed = scraper._parse_video_renderer(renderer, config, surface="shorts")  # noqa: SLF001
    assert parsed is not None
    assert parsed.is_short is True
    assert parsed.source_surface == "shorts"
    assert parsed.title == ""
    assert parsed.description == "RHOSLC short"
    assert parsed.url == "https://www.youtube.com/shorts/short12345"


def test_youtube_fetch_transcript_reads_watch_page_caption_tracks_without_ytdlp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    html = """
    <html><body><script>
    var ytInitialPlayerResponse = {"captions":{"playerCaptionsTracklistRenderer":{"captionTracks":[
      {"baseUrl":"https://captions.test/track.vtt?fmt=vtt","languageCode":"en","name":{"simpleText":"English"}}
    ]}}};
    </script></body></html>
    """
    calls: list[str] = []

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        del kwargs
        calls.append(url)
        if "captions.test" in url:
            return _FakeResponse(
                status_code=200,
                payload={},
                text=(
                    "WEBVTT\n\n"
                    "00:00:00.000 --> 00:00:01.000\n"
                    "You guys!\n\n"
                    "00:00:01.000 --> 00:00:03.000\n"
                    "Seriously! What about Britani?\n"
                ),
            )
        return _FakeResponse(status_code=200, payload={}, text=html)

    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr("trr_backend.socials.youtube.scraper.shutil.which", lambda _name: None)

    payload = scraper.fetch_transcript("short-vid")

    assert payload["error"] is None
    assert payload["language"] == "en"
    assert payload["source"] == "manual_captions"
    assert "You guys!" in payload["text"]
    assert any("watch?v=short-vid" in call for call in calls)
    assert any("captions.test/track.vtt" in call for call in calls)


def test_youtube_parse_video_renderer_extracts_channel_avatar() -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(channel_handle="bravo", keywords=[])
    renderer = {
        "videoId": "vid123",
        "title": {"runs": [{"text": "RHOSLC clip"}]},
        "shortBylineText": {"runs": [{"text": "@Bravo"}]},
        "channelThumbnailSupportedRenderers": {
            "channelThumbnailWithLinkRenderer": {
                "thumbnail": {
                    "thumbnails": [
                        {"url": "https://images.test/channel-small.jpg", "width": 32, "height": 32},
                        {"url": "https://images.test/channel-large.jpg", "width": 88, "height": 88},
                    ]
                }
            }
        },
    }

    parsed = scraper._parse_video_renderer(renderer, config)  # noqa: SLF001
    assert parsed is not None
    assert parsed.user_avatar_url == "https://images.test/channel-large.jpg"


def test_youtube_scrape_backfills_channel_avatar_and_title_from_channel_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        keywords=[],
        date_start=datetime(2026, 1, 1, tzinfo=UTC),
        date_end=datetime(2026, 1, 31, tzinfo=UTC),
    )
    channel_payload = {
        "metadata": {
            "channelMetadataRenderer": {
                "title": "Bravo",
                "externalId": "UC123",
                "avatar": {
                    "thumbnails": [
                        {
                            "url": "https://yt3.googleusercontent.com/avatar=s88-c-k-c0x00ffffff-no-rj",
                            "width": 88,
                            "height": 88,
                        }
                    ]
                },
            }
        }
    }
    parsed_video = YouTubeVideo(
        video_id="vid123",
        title="RHOSLC clip",
        description="",
        date_time="2026-01-02 12:00:00",
        published_at=int(datetime(2026, 1, 2, tzinfo=UTC).timestamp()),
        channel_id="",
        channel_title="",
        duration="PT60S",
        duration_seconds=60,
        views=100,
        likes=0,
        comments=0,
        url="https://www.youtube.com/watch?v=vid123",
        thumbnail_url="https://images.test/thumb.jpg",
        tags=[],
        keywords_matched=[],
        user_avatar_url=None,
    )

    def _fake_fetch_channel_videos(handle: str, delay: float, surface: str = "videos", **_kw: object) -> dict | None:
        return channel_payload if surface == "videos" else None

    monkeypatch.setattr(scraper, "fetch_channel_videos", _fake_fetch_channel_videos)
    monkeypatch.setattr(
        scraper,
        "_process_video_data",
        lambda data, cfg, surface="videos", target_handle=None, ownership_filtered_counter=None, return_stats=False: (
            (
                [parsed_video],
                {
                    "checked_renderers": 1,
                    "before_window_items": 0,
                    "after_window_items": 0,
                    "window_candidate_items": 1,
                    "timestamp_unknown": 0,
                    "in_range_hits": 1,
                },
            )
            if return_stats
            else [parsed_video]
        ),
    )
    monkeypatch.setattr(scraper, "_extract_channel_continuation_token", lambda data: None)
    monkeypatch.setattr(scraper, "_enrich_videos_via_ytdlp", lambda videos, delay=1.0, **_kw: None)

    videos = scraper.scrape(config)

    assert len(videos) == 1
    assert videos[0].channel_id == "UC123"
    assert videos[0].channel_title == "Bravo"
    assert videos[0].user_avatar_url == "https://yt3.googleusercontent.com/avatar=s1024-c-k-c0x00ffffff-no-rj"
    assert scraper.last_retrieval_meta["resolved_channel_title"] == "Bravo"
    assert scraper.last_retrieval_meta["resolved_channel_avatar_url"] == (
        "https://yt3.googleusercontent.com/avatar=s1024-c-k-c0x00ffffff-no-rj"
    )


def test_youtube_process_video_data_filters_non_matching_owner() -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(channel_handle="bravo", keywords=[])
    ownership_filtered = [0]
    renderers = [
        {
            "videoId": "vid-keep",
            "title": {"runs": [{"text": "RHOSLC recap"}]},
            "ownerText": {
                "runs": [
                    {
                        "text": "@Bravo",
                        "navigationEndpoint": {"browseEndpoint": {"canonicalBaseUrl": "/@Bravo"}},
                    }
                ]
            },
        },
        {
            "videoId": "vid-drop",
            "title": {"runs": [{"text": "RHOSLC recap"}]},
            "ownerText": {
                "runs": [
                    {
                        "text": "@OtherNetwork",
                        "navigationEndpoint": {"browseEndpoint": {"canonicalBaseUrl": "/@OtherNetwork"}},
                    }
                ]
            },
        },
    ]
    scraper._iter_video_renderers = lambda _data: iter(renderers)  # type: ignore[method-assign]

    videos = scraper._process_video_data(  # noqa: SLF001
        {"contents": {}},
        config,
        surface="videos",
        target_handle="bravo",
        ownership_filtered_counter=ownership_filtered,
    )
    assert isinstance(videos, list)
    assert [video.video_id for video in videos] == ["vid-keep"]
    assert ownership_filtered[0] == 1


def test_youtube_matches_keywords_can_be_disabled() -> None:
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        keywords=["RHOSLC"],
        enforce_keyword_filter=False,
    )
    assert config.matches_keywords("Generic Bravo trailer with no show terms") is True


def test_youtube_fetch_comments_applies_request_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = YouTubeScraper()
    captured_get: dict[str, object] = {}
    captured_post: dict[str, object] = {}

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        captured_get["url"] = url
        captured_get["timeout"] = kwargs.get("timeout")
        return _FakeResponse(status_code=200, payload={}, text="<html></html>")

    def _fake_post(url: str, **kwargs: object) -> _FakeResponse:
        captured_post["url"] = url
        captured_post["timeout"] = kwargs.get("timeout")
        return _FakeResponse(status_code=200, payload={})

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper, "_extract_ytinital_data", lambda text: {"contents": {}})
    monkeypatch.setattr(scraper, "_extract_comment_continuation", lambda data: "token-1")
    monkeypatch.setattr(scraper, "_build_comment_entity_index", lambda data: {})
    monkeypatch.setattr(scraper, "_parse_comment_response", lambda data: ([], None))
    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(scraper.session, "post", _fake_post)

    comments = scraper.fetch_comments("vid-123", max_comments=10, fetch_replies=False, delay=0)
    assert comments == []
    assert captured_get["timeout"] == scraper.REQUEST_TIMEOUT_SECONDS
    assert captured_post["timeout"] == scraper.REQUEST_TIMEOUT_SECONDS


def test_youtube_enrich_via_ytdlp_backfills_duration_when_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = YouTubeScraper()
    video = YouTubeVideo(
        video_id="qBSM51RWLAw",
        title="And that's all in one season!",
        description="#RHOSLC",
        date_time="2025-08-28 14:28:26",
        published_at=1756391306,
        channel_id="",
        channel_title="Bravo",
        duration="",
        duration_seconds=0,
        views=44600,
        likes=1200,
        comments=70,
        url="https://www.youtube.com/shorts/qBSM51RWLAw",
        thumbnail_url="https://example.com/thumb.jpg",
        tags=[],
        keywords_matched=["RHOSLC"],
        is_short=True,
        source_surface="shorts",
    )

    payload = {"duration": 51, "view_count": 44600, "like_count": 1200, "comment_count": 70}

    monkeypatch.setattr("trr_backend.socials.youtube.scraper.shutil.which", lambda _name: "/usr/local/bin/yt-dlp")
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr=""),
    )

    scraper._enrich_videos_via_ytdlp([video], delay=0)  # noqa: SLF001

    assert video.duration_seconds == 51
    assert video.duration == "PT51S"


def test_youtube_extract_shorts_like_count_from_button_bar_html() -> None:
    scraper = YouTubeScraper()
    html = """
    <div id="button-bar">
      <reel-action-bar-view-model>
        <like-button-view-model>
          <toggle-button-view-model>
            <button-view-model>
              <label>
                <div>
                  <span
                    class="yt-core-attributed-string
                    yt-core-attributed-string--white-space-pre-wrap
                    yt-core-attributed-string--text-alignment-center
                    yt-core-attributed-string--word-wrapping"
                    role="text"
                  >262</span>
                </div>
              </label>
            </button-view-model>
          </toggle-button-view-model>
        </like-button-view-model>
      </reel-action-bar-view-model>
    </div>
    """

    assert scraper._extract_shorts_like_count_from_html(html) == 262  # noqa: SLF001


def test_youtube_enrich_via_ytdlp_backfills_shorts_likes_from_html(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    video = YouTubeVideo(
        video_id="qBSM51RWLAw",
        title="And that's all in one season!",
        description="#RHOSLC",
        date_time="2025-08-28 14:28:26",
        published_at=1756391306,
        channel_id="",
        channel_title="Bravo",
        duration="",
        duration_seconds=0,
        views=44600,
        likes=0,
        comments=0,
        url="https://www.youtube.com/shorts/qBSM51RWLAw",
        thumbnail_url="https://example.com/thumb.jpg",
        tags=[],
        keywords_matched=["RHOSLC"],
        is_short=True,
        source_surface="shorts",
    )
    payload = {"duration": 51, "view_count": 44600, "comment_count": 70}
    called_urls: list[str] = []
    html = """
    <div id="button-bar">
      <reel-action-bar-view-model>
        <like-button-view-model>
          <toggle-button-view-model>
            <button-view-model>
              <label><div><span>262</span></div></label>
            </button-view-model>
          </toggle-button-view-model>
        </like-button-view-model>
      </reel-action-bar-view-model>
    </div>
    """

    monkeypatch.setattr("trr_backend.socials.youtube.scraper.shutil.which", lambda _name: "/usr/local/bin/yt-dlp")
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *args, **kwargs: SimpleNamespace(returncode=0, stdout=json.dumps(payload), stderr=""),
    )
    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        del kwargs
        called_urls.append(url)
        return _FakeResponse(status_code=200, payload={}, text=html)

    monkeypatch.setattr(scraper.session, "get", _fake_get)

    scraper._enrich_videos_via_ytdlp([video], delay=0)  # noqa: SLF001

    assert video.likes == 262
    assert video.comments == 70
    assert called_urls == ["https://www.youtube.com/shorts/qBSM51RWLAw"]


def test_youtube_estimate_publish_date_parses_absolute_premiere_date() -> None:
    scraper = YouTubeScraper()
    ts = scraper._estimate_publish_date("Premiered Oct 3, 2025")  # noqa: SLF001
    expected = int(datetime(2025, 10, 3, tzinfo=UTC).timestamp())
    assert ts == expected


def test_youtube_fetch_precise_publish_timestamp_parses_iso_upload_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    html = (
        '<script>{"uploadDate":"2025-10-02T06:00:06-07:00"}</script>'
        '<meta itemprop="datePublished" content="2025-10-02T06:00:06-07:00">'
    )
    calls = 0

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        nonlocal calls
        del url, kwargs
        calls += 1
        return _FakeResponse(status_code=200, payload={}, text=html)

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)

    expected = int(datetime.fromisoformat("2025-10-02T06:00:06-07:00").timestamp())
    first = scraper._fetch_precise_publish_timestamp("vid-1", delay=0)  # noqa: SLF001
    second = scraper._fetch_precise_publish_timestamp("vid-1", delay=0)  # noqa: SLF001

    assert first == expected
    assert second == expected
    assert calls == 1


def test_youtube_fetch_precise_publish_timestamp_falls_back_to_shorts_page(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    responses = {
        "https://www.youtube.com/watch?v=short-vid": "<html><body>watch page without upload date</body></html>",
        "https://www.youtube.com/shorts/short-vid": (
            '<script>{"uploadDate":"2025-11-18T10:00:53-08:00"}</script>'
            '<meta itemprop="datePublished" content="2025-11-18T10:00:53-08:00">'
        ),
    }
    called_urls: list[str] = []

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        del kwargs
        called_urls.append(url)
        return _FakeResponse(status_code=200, payload={}, text=responses[url])

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)

    expected = int(datetime.fromisoformat("2025-11-18T10:00:53-08:00").timestamp())
    resolved = scraper._fetch_precise_publish_timestamp("short-vid", delay=0)  # noqa: SLF001

    assert resolved == expected
    assert called_urls == [
        "https://www.youtube.com/watch?v=short-vid",
        "https://www.youtube.com/shorts/short-vid",
    ]


def test_youtube_process_video_data_refines_month_precision_dates(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        keywords=["RHOSLC"],
        date_start=datetime(2025, 10, 1, tzinfo=UTC),
        date_end=datetime(2025, 10, 8, tzinfo=UTC),
    )
    out_of_range_estimate = int(datetime(2025, 11, 15, tzinfo=UTC).timestamp())
    precise_in_range = int(datetime(2025, 10, 3, tzinfo=UTC).timestamp())
    fetched: list[str] = []

    renderer = {
        "videoId": "vid-precise-1",
        "title": {"runs": [{"text": "RHOSLC preview"}]},
        "descriptionSnippet": {"runs": [{"text": "Bravo clip"}]},
        "publishedTimeText": {"simpleText": "4 months ago"},
        "thumbnail": {"thumbnails": [{"url": "https://example.com/thumb.jpg"}]},
    }

    monkeypatch.setattr(scraper, "_iter_video_renderers", lambda _data: iter([renderer]))
    monkeypatch.setattr(scraper, "_estimate_publish_date", lambda _text: out_of_range_estimate)

    def _fake_precise(video_id: str, delay: float = 2.0, **_kw: object) -> int:
        del delay
        fetched.append(video_id)
        return precise_in_range

    monkeypatch.setattr(scraper, "_fetch_precise_publish_timestamp", _fake_precise)

    videos = scraper._process_video_data({}, config)  # noqa: SLF001

    assert fetched == ["vid-precise-1"]
    assert len(videos) == 1
    assert videos[0].published_at == precise_in_range


def test_youtube_process_video_data_refines_low_precision_even_when_initially_in_range(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        keywords=["RHOSLC"],
        date_start=datetime(2025, 8, 15, tzinfo=UTC),
        date_end=datetime(2026, 2, 20, tzinfo=UTC),
    )
    coarse_in_range = int(datetime(2025, 10, 22, tzinfo=UTC).timestamp())
    precise_expected = int(datetime(2025, 10, 2, tzinfo=UTC).timestamp())
    fetched: list[str] = []

    renderer = {
        "videoId": "vid-precise-2",
        "title": {"runs": [{"text": "RHOSLC clip"}]},
        "descriptionSnippet": {"runs": [{"text": "Bravo recap"}]},
        "publishedTimeText": {"simpleText": "4 months ago"},
        "thumbnail": {"thumbnails": [{"url": "https://example.com/thumb2.jpg"}]},
    }

    monkeypatch.setattr(scraper, "_iter_video_renderers", lambda _data: iter([renderer]))
    monkeypatch.setattr(scraper, "_estimate_publish_date", lambda _text: coarse_in_range)

    def _fake_precise(video_id: str, delay: float = 2.0, **_kw: object) -> int:
        del delay
        fetched.append(video_id)
        return precise_expected

    monkeypatch.setattr(scraper, "_fetch_precise_publish_timestamp", _fake_precise)

    videos = scraper._process_video_data({}, config)  # noqa: SLF001

    assert fetched == ["vid-precise-2"]
    assert len(videos) == 1
    assert videos[0].published_at == precise_expected


def test_youtube_process_video_data_skips_undated_shorts_for_bounded_windows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        keywords=["RHOSLC"],
        date_start=datetime(2025, 8, 15, tzinfo=UTC),
        date_end=datetime(2025, 9, 16, tzinfo=UTC),
    )
    renderer = {
        "videoId": "short-undated-1",
        "title": {"runs": [{"text": "RHOSLC short"}]},
        "descriptionSnippet": {"runs": [{"text": "Bravo short"}]},
        "publishedTimeText": {"simpleText": ""},
        "navigationEndpoint": {"commandMetadata": {"webCommandMetadata": {"url": "/shorts/short-undated-1"}}},
        "thumbnail": {"thumbnails": [{"url": "https://example.com/thumb-short.jpg"}]},
    }

    monkeypatch.setattr(scraper, "_iter_video_renderers", lambda _data: iter([renderer]))
    monkeypatch.setattr(scraper, "_fetch_precise_publish_timestamp", lambda _video_id, delay=2.0, **_kw: 0)

    result = scraper._process_video_data({}, config, surface="shorts", return_stats=True)  # noqa: SLF001

    assert isinstance(result, tuple)
    videos, stats = result
    assert videos == []
    assert stats["timestamp_unknown"] == 1
    assert stats["shorts_undated_skipped"] == 1


def test_youtube_search_via_ytdlp_uses_date_aware_mode_for_windowed_scrapes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        keywords=["RHOSLC"],
        date_start=datetime(2025, 10, 1, tzinfo=UTC),
        date_end=datetime(2025, 10, 8, tzinfo=UTC),
    )
    commands: list[list[str]] = []

    def _fake_run(cmd: list[str], capture_output: bool, text: bool, timeout: int) -> SimpleNamespace:
        del capture_output, text, timeout
        commands.append(cmd)
        return SimpleNamespace(stdout="")

    monkeypatch.setattr(subprocess, "run", _fake_run)

    videos = scraper._search_via_ytdlp(config)  # noqa: SLF001

    assert videos == []
    assert commands
    assert any(any(arg.startswith("ytsearchdate200:RHOSLC bravo") for arg in cmd) for cmd in commands)
    assert any(any(arg.startswith("ytsearchdate200:bravo") for arg in cmd) for cmd in commands)


def test_youtube_ytdlp_owner_match_requires_exact_channel_id() -> None:
    scraper = YouTubeScraper()
    matching = {"channel_id": "chan-1", "channel": "Bravo"}
    mismatched = {"channel_id": "chan-2", "channel": "Bravo"}

    assert (
        scraper._ytdlp_entry_matches_owner(  # noqa: SLF001
            matching,
            target_handle="bravo",
            target_channel_id="chan-1",
        )
        is True
    )
    assert (
        scraper._ytdlp_entry_matches_owner(  # noqa: SLF001
            mismatched,
            target_handle="bravo",
            target_channel_id="chan-1",
        )
        is False
    )


def test_facebook_extract_owner_avatar_url_prefers_owner_fields() -> None:
    scraper = FacebookScraper()
    html_text = '"owner_as_page":{"name":"BravoTV","profile_picture":{"uri":"https:\\/\\/images.test\\/fb-avatar.jpg"}}'
    avatar = scraper._extract_owner_avatar_url(html_text)  # noqa: SLF001
    assert avatar == "https://images.test/fb-avatar.jpg"


def test_facebook_extract_post_urls_skips_page_level_photos_url() -> None:
    scraper = FacebookScraper()

    urls = scraper._extract_post_urls(  # noqa: SLF001
        '<a href="https://www.facebook.com/Bravo/photos/">photos</a>',
        handle="bravo",
    )

    assert urls == []


def test_facebook_scrape_bounded_window_skips_undated_shell_candidates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = FacebookScraper(cookies={"c_user": "1", "xs": "token"})
    config = FacebookScrapeConfig(
        page_handle="bravo",
        date_start=datetime(2025, 9, 24, tzinfo=UTC),
        date_end=datetime(2025, 10, 1, tzinfo=UTC),
        include_reels=False,
        include_photos=False,
        max_pages=1,
    )

    monkeypatch.setattr(scraper, "_playwright_fallback_enabled", lambda: False)

    def _fake_fetch_html(url: str, *, delay_seconds: float, referer: str | None = None, **_kw: object) -> str:
        del delay_seconds, referer
        if url == "https://www.facebook.com/bravo":
            return '<a href="https://www.facebook.com/Bravo/posts/pfbid123">candidate</a>'
        return "<html><body>shell</body></html>"

    monkeypatch.setattr(scraper, "_fetch_html", _fake_fetch_html)

    posts = scraper.scrape(config)

    assert posts == []
    assert int(scraper.last_retrieval_meta.get("matched_posts") or 0) == 0


def test_facebook_scrape_retries_shell_candidates_with_playwright(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = FacebookScraper(cookies={"c_user": "1", "xs": "token"})
    config = FacebookScrapeConfig(
        page_handle="bravo",
        date_start=datetime(2025, 9, 24, tzinfo=UTC),
        date_end=datetime(2025, 10, 1, tzinfo=UTC),
        include_reels=False,
        include_photos=False,
        max_pages=1,
    )
    candidate_url = "https://www.facebook.com/Bravo/posts/pfbid123"
    candidate_ts = int(datetime(2025, 9, 25, 1, 0, tzinfo=UTC).timestamp())
    playwright_calls: list[str] = []

    monkeypatch.setattr(scraper, "_playwright_fallback_enabled", lambda: True)
    monkeypatch.setattr(scraper, "_scrape_feed_with_scroll", lambda handle, cfg: [(candidate_url, "feed")])

    def _fake_fetch_html(url: str, *, delay_seconds: float, referer: str | None = None, **_kw: object) -> str:
        del delay_seconds, referer
        return "<html><body>shell</body></html>"

    def _fake_fetch_html_with_playwright(
        url: str,
        *,
        delay_seconds: float,
        referer: str | None = None,
        **_kw: object,
    ) -> str:
        del delay_seconds, referer
        playwright_calls.append(url)
        return (
            '<meta property="og:url" content="https://www.facebook.com/Bravo/posts/123456" />'
            '<meta property="og:title" content="Watch #RHOSLC tonight" />'
            f'"creation_time":{candidate_ts}'
            '"message":{"text":"Watch #RHOSLC tonight"}'
        )

    monkeypatch.setattr(scraper, "_fetch_html", _fake_fetch_html)
    monkeypatch.setattr(scraper, "_fetch_html_with_playwright", _fake_fetch_html_with_playwright)

    posts = scraper.scrape(config)

    assert [post.post_id for post in posts] == ["123456"]
    assert playwright_calls == [candidate_url]
    assert int(scraper.last_retrieval_meta.get("matched_posts") or 0) == 1


def test_threads_build_post_from_html_extracts_user_avatar() -> None:
    scraper = ThreadsScraper()
    html_text = """
      <meta property="og:url" content="https://www.threads.com/@bravotv/post/C12345" />
      <meta property="og:description" content="RHOSLC teaser" />
      "profile_pic_url":"https:\\/\\/images.test\\/threads-avatar.jpg"
    """
    post = scraper._build_post_from_html(  # noqa: SLF001
        url="https://www.threads.com/@bravotv/post/C12345",
        html_text=html_text,
        username="bravotv",
    )
    assert post.user_avatar_url == "https://images.test/threads-avatar.jpg"


def test_twitter_extract_media_urls_from_link_preview_card() -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    media_urls, preview_count = scraper._extract_media_urls_from_tweet(  # noqa: SLF001
        tweet_payload={
            "entities": {
                "urls": [{"expanded_url": "https://t.co/x"}],
            }
        },
        result_payload={
            "card": {
                "binding_values": [
                    {"key": "photo_image_full_size_original", "value": {"string_value": "https://pbs.twimg.com/a.jpg"}}
                ]
            }
        },
    )

    assert media_urls == ["https://pbs.twimg.com/a.jpg"]
    assert preview_count == 1


def test_twitter_reply_fetch_retries_with_missing_feature_flags(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "abc123"  # bypass network hash discovery
    scraper._search_hash = "def456"

    requested_urls: list[str] = []

    first = _FakeResponse(
        status_code=400,
        payload={
            "errors": [
                {
                    "message": "The following features cannot be null: foo_flag, bar_flag",
                    "code": 336,
                }
            ]
        },
    )
    second = _FakeResponse(
        status_code=200,
        payload={"data": {"threaded_conversation_with_injections_v2": {"instructions": []}}},
    )

    responses = [first, second]

    def _fake_get(url: str, **_: object) -> _FakeResponse:
        requested_urls.append(url)
        return responses.pop(0)

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(scraper, "_fetch_tweet_replies_via_search", lambda **_kwargs: [])

    replies = scraper.fetch_tweet_replies("tweet-1", delay=0)
    assert replies == []
    assert len(requested_urls) == 2

    second_query = parse_qs(urlparse(requested_urls[1]).query)
    second_features = json.loads(second_query["features"][0])
    assert second_features["foo_flag"] is False
    assert second_features["bar_flag"] is False


def test_twitter_reply_fetch_rediscover_hashes_after_404(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "oldhash"
    scraper._search_hash = "searchhash"

    requested_urls: list[str] = []
    requested_timeouts: list[object] = []
    discover_calls = 0

    responses = [
        _FakeResponse(status_code=404, payload={"errors": [{"message": "not found"}]}),
        _FakeResponse(
            status_code=200,
            payload={"data": {"threaded_conversation_with_injections_v2": {"instructions": []}}},
        ),
    ]

    def _fake_discover() -> None:
        nonlocal discover_calls
        discover_calls += 1
        if scraper._detail_hash is None:
            scraper._detail_hash = "newhash"

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        requested_urls.append(url)
        requested_timeouts.append(kwargs.get("timeout"))
        return responses.pop(0)

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper, "_discover_graphql_hashes", _fake_discover)
    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(scraper, "_fetch_tweet_replies_via_search", lambda **_kwargs: [])

    replies = scraper.fetch_tweet_replies("tweet-1", delay=0)
    assert replies == []
    assert discover_calls >= 1
    assert len(requested_urls) == 2
    assert "/oldhash/TweetDetail" in requested_urls[0]
    assert "/newhash/TweetDetail" in requested_urls[1]
    assert all(timeout == scraper.REQUEST_TIMEOUT_SECONDS for timeout in requested_timeouts)


def test_twitter_reply_fetch_sets_reason_on_logical_api_error(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "abc123"
    scraper._search_hash = "def456"

    def _fake_get(url: str, **_: object) -> _FakeResponse:
        del url
        return _FakeResponse(status_code=200, payload={"errors": [{"message": "auth required"}]})

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(scraper, "_fetch_tweet_replies_via_search", lambda **_kwargs: [])

    replies = scraper.fetch_tweet_replies("tweet-1", delay=0)

    assert replies == []
    assert scraper.last_reply_fetch_reason == "api_errors"


def test_twitter_reply_fetch_falls_back_to_search_on_http_error(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "abc123"
    scraper._search_hash = "def456"

    def _fake_get(url: str, **_: object) -> _FakeResponse:
        del url
        return _FakeResponse(status_code=404, payload={"errors": [{"message": "not found"}]})

    fallback_reply = SimpleNamespace(tweet_id="reply-1")
    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_replies_via_search",
        lambda **_kwargs: [fallback_reply],
    )

    replies = scraper.fetch_tweet_replies("tweet-1", delay=0)

    assert replies == [fallback_reply]
    assert scraper.last_reply_fetch_reason is None


def test_twitter_fetch_public_tweet_summary_includes_reply_count_and_media(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper()

    payload = {
        "id_str": "123",
        "text": "photo drop https://t.co/media123 details https://t.co/news456",
        "favorite_count": 77,
        "conversation_count": 89,
        "entities": {
            "media": [
                {
                    "url": "https://t.co/media123",
                    "expanded_url": "https://twitter.com/BravoTV/status/123/photo/1",
                }
            ],
            "urls": [
                {
                    "url": "https://t.co/news456",
                    "expanded_url": "https://www.bravotv.com/news/story",
                }
            ],
        },
        "user": {
            "id_str": "u-1",
            "name": "Bravo",
            "screen_name": "BravoTV",
            "profile_image_url_https": "https://pbs.twimg.com/profile_images/bravo.jpg",
        },
        "video": {
            "variants": [
                {"type": "video/mp4", "src": "https://video.twimg.com/vid/480x270/a.mp4"},
                {"type": "video/mp4", "src": "https://video.twimg.com/vid/1280x720/b.mp4"},
            ]
        },
        "mediaDetails": [
            {
                "media_url_https": "https://pbs.twimg.com/media/thumb.jpg",
                "video_info": {
                    "variants": [
                        {"content_type": "video/mp4", "url": "https://video.twimg.com/vid/640x360/c.mp4"},
                    ]
                },
            }
        ],
    }

    def _fake_get(url: str, **_: object) -> _FakeResponse:
        assert "cdn.syndication.twimg.com/tweet-result" in url
        return _FakeResponse(status_code=200, payload=payload)

    monkeypatch.setattr(scraper.session, "get", _fake_get)

    summary = scraper.fetch_public_tweet_summary("123")

    assert summary is not None
    assert summary["tweet_id"] == "123"
    assert summary["username"] == "BravoTV"
    assert summary["display_name"] == "Bravo"
    assert summary["user_profile_url"] == "https://x.com/BravoTV"
    assert summary["user_avatar_url"] == "https://pbs.twimg.com/profile_images/bravo.jpg"
    assert summary["likes"] == 77
    assert summary["replies"] == 89
    assert summary["text"] == "photo drop details https://t.co/news456"
    assert "https://video.twimg.com/vid/1280x720/b.mp4" in summary["media_urls"]
    assert "https://pbs.twimg.com/media/thumb.jpg" in summary["media_urls"]


def test_twitter_parse_tweet_result_reads_username_from_core_fallback() -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})

    parsed = scraper._parse_tweet_result(  # noqa: SLF001
        {
            "__typename": "Tweet",
            "legacy": {
                "id_str": "123",
                "full_text": "hello",
                "favorite_count": 1,
                "retweet_count": 2,
                "reply_count": 3,
                "quote_count": 4,
                "created_at": "Thu Feb 13 12:34:56 +0000 2026",
            },
            "core": {
                "user_results": {
                    "result": {
                        "rest_id": "999",
                        "legacy": {"profile_image_url_https": "https://pbs.twimg.com/profile_images/test.jpg"},
                        "core": {"screen_name": "tester", "name": "Test User"},
                        "is_blue_verified": True,
                    }
                }
            },
            "views": {"count": "10"},
        },
        TwitterScrapeConfig(query="x", date_start=datetime(2026, 2, 1), date_end=datetime(2026, 2, 14)),
    )
    assert parsed is not None
    assert parsed.username == "tester"
    assert parsed.display_name == "Test User"
    assert parsed.user_verified is True
    assert parsed.user_id == "999"
    assert parsed.user_profile_url == "https://x.com/tester"
    assert parsed.user_avatar_url == "https://pbs.twimg.com/profile_images/test.jpg"


def test_twitter_fetch_tweet_detail_summary_strips_media_url_tokens(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "detail-hash"
    scraper._search_hash = "search-hash"

    payload = {
        "data": {
            "threaded_conversation_with_injections_v2": {
                "instructions": [
                    {
                        "type": "TimelineAddEntries",
                        "entries": [
                            {
                                "entryId": "tweet-123",
                                "content": {
                                    "itemContent": {
                                        "tweet_results": {
                                            "result": {
                                                "__typename": "Tweet",
                                                "legacy": {
                                                    "id_str": "123",
                                                    "full_text": "clip https://t.co/media123 read https://t.co/news456",
                                                    "created_at": "Thu Feb 13 12:34:56 +0000 2026",
                                                    "favorite_count": 1,
                                                    "reply_count": 2,
                                                    "retweet_count": 3,
                                                    "quote_count": 4,
                                                    "extended_entities": {
                                                        "media": [
                                                            {
                                                                "type": "photo",
                                                                "url": "https://t.co/media123",
                                                                "media_url_https": "https://pbs.twimg.com/media/test.jpg",
                                                            }
                                                        ]
                                                    },
                                                    "entities": {
                                                        "urls": [
                                                            {
                                                                "url": "https://t.co/news456",
                                                                "expanded_url": "https://www.bravotv.com/news/story",
                                                            }
                                                        ]
                                                    },
                                                },
                                                "core": {
                                                    "user_results": {
                                                        "result": {
                                                            "core": {"screen_name": "BravoTV", "name": "Bravo"},
                                                            "legacy": {
                                                                "profile_image_url_https": "https://images.test/avatar.jpg"
                                                            },
                                                        }
                                                    }
                                                },
                                                "views": {"count": "5"},
                                            }
                                        }
                                    }
                                },
                            }
                        ],
                    }
                ]
            }
        }
    }

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_discover_graphql_hashes", lambda: None)
    monkeypatch.setattr(scraper, "_get_headers", lambda: {})
    monkeypatch.setattr(
        scraper.session, "get", lambda *_args, **_kwargs: _FakeResponse(status_code=200, payload=payload)
    )

    summary = scraper.fetch_tweet_detail_summary("123", delay=0)
    assert summary is not None
    assert summary["text"] == "clip read https://t.co/news456"


def test_twitter_parse_tweet_result_strips_media_url_tokens_from_text() -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})

    parsed = scraper._parse_tweet_result(  # noqa: SLF001
        {
            "__typename": "Tweet",
            "legacy": {
                "id_str": "124",
                "full_text": "clip https://t.co/media123 and read https://t.co/news456",
                "favorite_count": 1,
                "retweet_count": 2,
                "reply_count": 3,
                "quote_count": 4,
                "created_at": "Thu Feb 13 12:34:56 +0000 2026",
                "extended_entities": {
                    "media": [
                        {
                            "type": "photo",
                            "url": "https://t.co/media123",
                            "media_url_https": "https://pbs.twimg.com/media/test.jpg",
                        }
                    ]
                },
                "entities": {
                    "urls": [{"url": "https://t.co/news456", "expanded_url": "https://www.bravotv.com/news/story"}]
                },
            },
            "core": {
                "user_results": {
                    "result": {
                        "core": {"screen_name": "tester", "name": "Test User"},
                    }
                }
            },
            "views": {"count": "10"},
        },
        TwitterScrapeConfig(query="x", date_start=datetime(2026, 2, 1), date_end=datetime(2026, 2, 14)),
    )
    assert parsed is not None
    assert parsed.text == "clip and read https://t.co/news456"


def test_twitter_parse_syndication_tweet_strips_media_tco_from_url_entities() -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    parsed = scraper._parse_syndication_tweet(  # noqa: SLF001
        {
            "id_str": "125",
            "created_at": "Thu Feb 13 12:34:56 +0000 2026",
            "text": "photo https://t.co/media123 story https://t.co/news456",
            "entities": {
                "urls": [
                    {
                        "url": "https://t.co/media123",
                        "expanded_url": "https://x.com/BravoTV/status/125/photo/1",
                    },
                    {
                        "url": "https://t.co/news456",
                        "expanded_url": "https://www.bravotv.com/news/story",
                    },
                ]
            },
            "user": {"screen_name": "BravoTV", "name": "Bravo"},
        },
        TwitterScrapeConfig(query="x", date_start=datetime(2026, 2, 1), date_end=datetime(2026, 2, 14)),
    )
    assert parsed is not None
    assert parsed.text == "photo story https://t.co/news456"


def test_twitter_parse_tweet_result_detects_legacy_quote_fields() -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})

    parsed = scraper._parse_tweet_result(  # noqa: SLF001
        {
            "__typename": "Tweet",
            "legacy": {
                "id_str": "789",
                "full_text": "legacy quote",
                "favorite_count": 1,
                "retweet_count": 2,
                "reply_count": 3,
                "quote_count": 4,
                "created_at": "Thu Feb 13 12:34:56 +0000 2026",
                "is_quote_status": True,
                "quoted_status_id_str": "root-999",
            },
            "core": {
                "user_results": {
                    "result": {
                        "core": {"screen_name": "tester", "name": "Test User"},
                    }
                }
            },
            "views": {"count": "10"},
        },
        TwitterScrapeConfig(query="x", date_start=datetime(2026, 2, 1), date_end=datetime(2026, 2, 14)),
    )
    assert parsed is not None
    assert parsed.is_quote is True
    assert parsed.quoted_tweet_id == "root-999"


def test_twitter_parse_tweet_result_prefers_mp4_variant_for_video_media() -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})

    parsed = scraper._parse_tweet_result(  # noqa: SLF001
        {
            "__typename": "Tweet",
            "legacy": {
                "id_str": "456",
                "full_text": "video tweet",
                "favorite_count": 1,
                "retweet_count": 2,
                "reply_count": 3,
                "quote_count": 4,
                "created_at": "Thu Feb 13 12:34:56 +0000 2026",
                "extended_entities": {
                    "media": [
                        {
                            "type": "video",
                            "media_url_https": "https://pbs.twimg.com/ext_tw_video_thumb/456/pu/img/thumb.jpg",
                            "video_info": {
                                "variants": [
                                    {
                                        "content_type": "application/x-mpegURL",
                                        "url": "https://video.twimg.com/ext.m3u8",
                                    },
                                    {
                                        "bitrate": 832000,
                                        "content_type": "video/mp4",
                                        "url": "https://video.twimg.com/456-832.mp4",
                                    },
                                    {
                                        "bitrate": 2176000,
                                        "content_type": "video/mp4",
                                        "url": "https://video.twimg.com/456-2176.mp4",
                                    },
                                ]
                            },
                        }
                    ]
                },
            },
            "core": {"user_results": {"result": {"core": {"screen_name": "tester", "name": "Test User"}}}},
            "views": {"count": "10"},
        },
        TwitterScrapeConfig(query="x", date_start=datetime(2026, 2, 1), date_end=datetime(2026, 2, 14)),
    )

    assert parsed is not None
    assert parsed.media_urls == ["https://video.twimg.com/456-2176.mp4"]


def test_twitter_fetch_tweet_quotes_keeps_legacy_quote_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})

    payload = {
        "data": {
            "search_by_raw_query": {
                "search_timeline": {
                    "timeline": {
                        "instructions": [
                            {
                                "type": "TimelineAddEntries",
                                "entries": [
                                    {
                                        "entryId": "tweet-quote-1",
                                        "content": {
                                            "itemContent": {
                                                "tweet_results": {
                                                    "result": {
                                                        "__typename": "Tweet",
                                                        "legacy": {
                                                            "id_str": "quote-1",
                                                            "full_text": "quoted reply",
                                                            "favorite_count": 5,
                                                            "retweet_count": 0,
                                                            "reply_count": 0,
                                                            "quote_count": 0,
                                                            "created_at": "Thu Feb 13 12:34:56 +0000 2026",
                                                            "is_quote_status": True,
                                                            "quoted_status_id_str": "root-123",
                                                        },
                                                        "core": {
                                                            "user_results": {
                                                                "result": {
                                                                    "core": {
                                                                        "screen_name": "viewer",
                                                                        "name": "Viewer",
                                                                    }
                                                                }
                                                            }
                                                        },
                                                        "views": {"count": "3"},
                                                    }
                                                }
                                            }
                                        },
                                    }
                                ],
                            }
                        ]
                    }
                }
            }
        }
    }

    captured_queries: list[str] = []

    def _fake_fetch_search(
        query: str,
        cursor: str | None = None,
        delay: float = 2.0,
        **kwargs,
    ) -> dict:
        del cursor, delay, kwargs
        captured_queries.append(query)
        return payload

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_quotes_via_tweet_detail", lambda *args, **kwargs: [])
    monkeypatch.setattr(scraper, "_fetch_search", _fake_fetch_search)

    quotes = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)

    assert len(quotes) == 1
    assert captured_queries[0] == "quoted_tweet_id:root-123"
    assert quotes[0].tweet_id == "quote-1"
    assert quotes[0].is_quote is True
    assert quotes[0].quoted_tweet_id == "root-123"


def test_twitter_fetch_tweet_quotes_sets_failure_reason_on_http_error(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    search_calls = 0

    def _fake_fetch_search(query: str, cursor: str | None = None, delay: float = 2.0, **kwargs) -> None:
        del query, cursor, delay, kwargs
        nonlocal search_calls
        search_calls += 1
        scraper._last_graphql_status_code = 404  # noqa: SLF001
        return None

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_quotes_via_tweet_detail", lambda *args, **kwargs: [])
    monkeypatch.setattr(scraper, "_fetch_tweet_quotes_via_playwright", lambda **kwargs: [])
    monkeypatch.setattr(scraper, "_discover_graphql_hashes", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_search", _fake_fetch_search)

    quotes = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)

    assert quotes == []
    assert search_calls == 2
    assert scraper.last_quote_fetch_reason == "http_404"


def test_twitter_fetch_tweet_quotes_falls_back_to_twikit(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"}, twikit_credentials={"auth_token": "a", "ct0": "b"})
    search_calls = 0

    def _fake_fetch_search(query: str, cursor: str | None = None, delay: float = 2.0, **kwargs) -> None:
        del query, cursor, delay, kwargs
        nonlocal search_calls
        search_calls += 1
        scraper._last_graphql_status_code = 404  # noqa: SLF001
        return None

    quote = Tweet(
        tweet_id="quote-77",
        date_time="",
        created_at=0,
        text="quote body",
        hashtags=[],
        mentions=[],
        likes=1,
        retweets=0,
        replies=0,
        quotes=0,
        views=0,
        url="https://x.com/viewer/status/quote-77",
        username="viewer",
        display_name="Viewer",
        user_verified=False,
        is_reply=False,
        is_retweet=False,
        is_quote=True,
        reply_to_tweet_id=None,
        quoted_tweet_id="root-123",
    )

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_quotes_via_tweet_detail", lambda *args, **kwargs: [])
    monkeypatch.setattr(scraper, "_discover_graphql_hashes", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_search", _fake_fetch_search)
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_quotes_via_twikit",
        lambda *, tweet_id, max_pages, delay, **_kw: [quote],  # noqa: ARG005
    )

    quotes = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)

    assert search_calls == 2
    assert len(quotes) == 1
    assert quotes[0].tweet_id == "quote-77"
    assert scraper.last_quote_fetch_reason is None


def test_twitter_fetch_tweet_quotes_falls_back_to_playwright(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token", "auth_token": "session-token"})
    quote = Tweet(
        tweet_id="quote-playwright-1",
        date_time="",
        created_at=0,
        text="quote body",
        hashtags=[],
        mentions=[],
        likes=1,
        retweets=0,
        replies=0,
        quotes=0,
        views=0,
        url="https://x.com/viewer/status/quote-playwright-1",
        username="viewer",
        display_name="Viewer",
        user_verified=False,
        is_reply=False,
        is_retweet=False,
        is_quote=True,
        reply_to_tweet_id=None,
        quoted_tweet_id="root-123",
    )

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_tweet_quotes_via_search", lambda **kwargs: [])
    monkeypatch.setattr(scraper, "_fetch_quotes_via_tweet_detail", lambda *args, **kwargs: [])
    monkeypatch.setattr(scraper, "_fetch_tweet_quotes_via_playwright", lambda **kwargs: [quote])

    quotes = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)

    assert len(quotes) == 1
    assert quotes[0].tweet_id == "quote-playwright-1"
    assert scraper.last_quote_fetch_reason is None
    assert scraper.last_quote_fetch_meta["source_used"] == "playwright"
    attempts = scraper.last_quote_fetch_meta["attempts"]
    assert any(a["source"] == "playwright" and a["count"] == 1 for a in attempts)


def test_twitter_fetch_tweet_quotes_prefers_search_before_tweet_detail(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    quote = Tweet(
        tweet_id="quote-search-1",
        date_time="",
        created_at=0,
        text="quote body",
        hashtags=[],
        mentions=[],
        likes=1,
        retweets=0,
        replies=0,
        quotes=0,
        views=0,
        url="https://x.com/viewer/status/quote-search-1",
        username="viewer",
        display_name="Viewer",
        user_verified=False,
        is_reply=False,
        is_retweet=False,
        is_quote=True,
        reply_to_tweet_id=None,
        quoted_tweet_id="root-123",
    )

    detail_called = {"value": False}
    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_fetch_quotes_via_tweet_detail",
        lambda *args, **kwargs: detail_called.__setitem__("value", True) or [],
    )
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_quotes_via_search",
        lambda **kwargs: [quote],
    )

    quotes = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)

    assert len(quotes) == 1
    assert quotes[0].tweet_id == "quote-search-1"
    assert detail_called["value"] is False


def test_twitter_fetch_tweet_quotes_populates_source_metadata(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    quote = Tweet(
        tweet_id="quote-detail-2",
        date_time="",
        created_at=0,
        text="quote body",
        hashtags=[],
        mentions=[],
        likes=1,
        retweets=0,
        replies=0,
        quotes=0,
        views=0,
        url="https://x.com/viewer/status/quote-detail-2",
        username="viewer",
        display_name="Viewer",
        user_verified=False,
        is_reply=False,
        is_retweet=False,
        is_quote=True,
        reply_to_tweet_id=None,
        quoted_tweet_id="root-123",
    )

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_tweet_quotes_via_search", lambda **kwargs: [])
    monkeypatch.setattr(scraper, "_fetch_quotes_via_tweet_detail", lambda *args, **kwargs: [quote])

    quotes = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)

    assert len(quotes) == 1
    assert scraper.last_quote_fetch_reason is None
    assert scraper.last_quote_fetch_meta["source_used"] == "tweet_detail"
    assert scraper.last_quote_fetch_meta["failure_reason"] is None
    # search_timeline is attempted first (primary), then tweet_detail (fallback)
    assert scraper.last_quote_fetch_meta["attempts"][0]["source"] == "search_timeline"
    assert scraper.last_quote_fetch_meta["attempts"][0]["count"] == 0
    assert scraper.last_quote_fetch_meta["attempts"][1]["source"] == "tweet_detail"
    assert scraper.last_quote_fetch_meta["attempts"][1]["count"] == 1


def test_twitter_fetch_tweet_quotes_caches_search_404_between_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"}, twikit_credentials={"auth_token": "a", "ct0": "b"})
    search_calls = 0

    quote = Tweet(
        tweet_id="quote-cache-1",
        date_time="",
        created_at=0,
        text="quote body",
        hashtags=[],
        mentions=[],
        likes=1,
        retweets=0,
        replies=0,
        quotes=0,
        views=0,
        url="https://x.com/viewer/status/quote-cache-1",
        username="viewer",
        display_name="Viewer",
        user_verified=False,
        is_reply=False,
        is_retweet=False,
        is_quote=True,
        reply_to_tweet_id=None,
        quoted_tweet_id="root-123",
    )

    def _fake_fetch_search(query: str, cursor: str | None = None, delay: float = 2.0, **kwargs) -> None:
        del query, cursor, delay, kwargs
        nonlocal search_calls
        search_calls += 1
        scraper._last_graphql_status_code = 404  # noqa: SLF001
        return None

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_quotes_via_tweet_detail", lambda *args, **kwargs: [])
    monkeypatch.setattr(scraper, "_discover_graphql_hashes", lambda: None)
    monkeypatch.setattr(scraper, "_fetch_search", _fake_fetch_search)
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_quotes_via_twikit",
        lambda *, tweet_id, max_pages, delay, **_kw: [quote],  # noqa: ARG005
    )

    first = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)
    second = scraper.fetch_tweet_quotes("root-123", delay=0, max_pages=1)

    assert len(first) == 1
    assert len(second) == 1
    assert search_calls == 2
    search_attempts = [a for a in scraper.last_quote_fetch_meta["attempts"] if a["source"] == "search_timeline"]
    assert search_attempts
    assert search_attempts[0]["failure_reason"] == "http_404"


def test_twitter_fetch_quotes_via_tweet_detail_parses_tweet_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "detail-hash"
    scraper._search_hash = "search-hash"

    payload = {
        "data": {
            "threaded_conversation_with_injections_v2": {
                "instructions": [
                    {
                        "type": "TimelineAddEntries",
                        "entries": [
                            {
                                "entryId": "tweet-root-123",
                                "content": {
                                    "itemContent": {"tweet_results": {"result": {"legacy": {"id_str": "root-123"}}}}
                                },
                            },
                            {
                                "entryId": "tweet-quote-123",
                                "content": {
                                    "itemContent": {
                                        "tweet_results": {
                                            "result": {
                                                "__typename": "Tweet",
                                                "legacy": {
                                                    "id_str": "quote-123",
                                                    "full_text": "quoted text",
                                                    "favorite_count": 2,
                                                    "retweet_count": 0,
                                                    "reply_count": 0,
                                                    "quote_count": 0,
                                                    "created_at": "Thu Feb 13 12:34:56 +0000 2026",
                                                    "is_quote_status": True,
                                                    "quoted_status_id_str": "root-123",
                                                },
                                                "core": {
                                                    "user_results": {
                                                        "result": {"core": {"screen_name": "viewer", "name": "Viewer"}}
                                                    }
                                                },
                                                "views": {"count": "3"},
                                            }
                                        }
                                    }
                                },
                            },
                        ],
                    }
                ]
            }
        }
    }

    def _fake_get(url: str, **kwargs: object) -> _FakeResponse:
        del url, kwargs
        return _FakeResponse(status_code=200, payload=payload)

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)

    quotes = scraper._fetch_quotes_via_tweet_detail("root-123", delay=0)  # noqa: SLF001

    assert len(quotes) == 1
    assert quotes[0].tweet_id == "quote-123"
    assert quotes[0].quoted_tweet_id == "root-123"


def test_mirror_tweet_media_populates_hosted_media_urls(monkeypatch: pytest.MonkeyPatch) -> None:
    from trr_backend.media import s3_mirror

    tweet = Tweet(
        tweet_id="tweet-1",
        date_time="",
        created_at=0,
        text="body",
        hashtags=[],
        mentions=[],
        likes=0,
        retweets=0,
        replies=0,
        quotes=0,
        views=0,
        url="https://x.com/a/status/tweet-1",
        username="a",
        display_name="A",
        user_verified=False,
        is_reply=False,
        is_retweet=False,
        is_quote=False,
        media_urls=["https://video.twimg.com/vid.mp4"],
    )

    monkeypatch.setattr(s3_mirror, "get_s3_client", lambda: object())
    monkeypatch.setattr(s3_mirror, "get_s3_bucket", lambda: "bucket")

    class _Result:
        def __init__(self, hosted_url: str, status: str):
            self.hosted_url = hosted_url
            self.status = status

    monkeypatch.setattr(
        s3_mirror,
        "mirror_urls_to_s3",
        lambda urls, **kwargs: [_Result("https://cdn.example.com/media/vid.mp4", "mirrored")],  # noqa: ARG005
    )

    mirrored = mirror_tweet_media([tweet])

    assert mirrored == {"tweet-1": ["https://cdn.example.com/media/vid.mp4"]}
    assert tweet.hosted_media_urls == ["https://cdn.example.com/media/vid.mp4"]


def test_twitter_fetch_tweet_replies_falls_back_to_twikit(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"}, twikit_credentials={"auth_token": "a", "ct0": "b"})

    def _raise_request(*_args, **_kwargs):
        response = requests.Response()
        response.status_code = 404
        raise requests.exceptions.HTTPError(response=response)

    reply = Tweet(
        tweet_id="reply-22",
        date_time="",
        created_at=0,
        text="reply body",
        hashtags=[],
        mentions=[],
        likes=0,
        retweets=0,
        replies=0,
        quotes=0,
        views=0,
        url="https://x.com/viewer/status/reply-22",
        username="viewer",
        display_name="Viewer",
        user_verified=False,
        is_reply=True,
        is_retweet=False,
        is_quote=False,
        reply_to_tweet_id="root-123",
        quoted_tweet_id=None,
    )

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_discover_graphql_hashes", lambda: None)
    monkeypatch.setattr(scraper.session, "get", _raise_request)
    monkeypatch.setattr(scraper, "_fetch_tweet_replies_via_search", lambda *, tweet_id, delay, max_pages, **_kw: [])  # noqa: ARG005
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_replies_via_twikit",
        lambda *, tweet_id, max_pages, delay, **_kw: [reply],  # noqa: ARG005
    )

    replies = scraper.fetch_tweet_replies("root-123", delay=0)

    assert len(replies) == 1
    assert replies[0].tweet_id == "reply-22"
    assert scraper.last_reply_fetch_reason is None


def test_twitter_parse_twikit_tweet_uses_safe_fields_and_extracts_media() -> None:
    scraper = TwitterScraper()
    config = TwitterScrapeConfig(query="", date_start=datetime.now(), date_end=datetime.now())
    raw_tweet = SimpleNamespace(
        id="reply-1",
        created_at="Thu Aug 14 10:30:00 +0000 2025",
        full_text="We are so back https://t.co/media123 details https://t.co/news456",
        text="",
        favorite_count=10,
        retweet_count=2,
        reply_count=3,
        quote_count=4,
        view_count=1200,
        in_reply_to="1956000357282406729",
        quoted_tweet=None,
        quoted_tweet_id="",
        retweeted_tweet_id="1956000357282406728",
        user=SimpleNamespace(
            screen_name="tvdeets",
            name="TV Deets",
            id="user-1",
            profile_image_url_https="https://images.test/avatar.jpg",
        ),
        _legacy={
            "quoted_status_id_str": "1956000357282406729",
            "extended_entities": {
                "media": [
                    {
                        "type": "video",
                        "url": "https://t.co/media123",
                        "video_info": {
                            "variants": [
                                {"content_type": "video/mp4", "url": "https://video.twimg.com/ext/abc.mp4"},
                            ]
                        },
                    },
                    {"type": "photo", "media_url_https": "https://pbs.twimg.com/media/abc.jpg"},
                ]
            },
            "entities": {
                "urls": [{"url": "https://t.co/news456", "expanded_url": "https://www.bravotv.com/news/story"}]
            },
        },
        _data={},
    )

    tweet = scraper._parse_twikit_tweet(raw_tweet, config)  # noqa: SLF001
    assert tweet is not None
    assert tweet.tweet_id == "reply-1"
    assert tweet.is_retweet is True
    assert tweet.is_quote is True
    assert tweet.quoted_tweet_id == "1956000357282406729"
    assert tweet.text == "We are so back details https://t.co/news456"
    assert "https://video.twimg.com/ext/abc.mp4" in tweet.media_urls
    assert "https://pbs.twimg.com/media/abc.jpg" in tweet.media_urls


def test_twitter_fetch_tweet_replies_respects_custom_search_and_twikit_page_limits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"}, twikit_credentials={"auth_token": "a", "ct0": "b"})

    def _raise_request(*_args, **_kwargs):
        response = requests.Response()
        response.status_code = 500
        raise requests.exceptions.HTTPError(response=response)

    search_pages: list[int] = []
    twikit_pages: list[int] = []
    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(scraper, "_discover_graphql_hashes", lambda: None)
    monkeypatch.setattr(scraper.session, "get", _raise_request)
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_replies_via_search",
        lambda **kwargs: search_pages.append(int(kwargs["max_pages"])) or [],
    )
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_replies_via_twikit",
        lambda **kwargs: twikit_pages.append(int(kwargs["max_pages"])) or [],
    )

    replies = scraper.fetch_tweet_replies(
        "1956000357282406729",
        delay=0.0,
        search_max_pages=17,
        twikit_max_pages=9,
    )
    assert replies == []
    assert search_pages == [17]
    assert twikit_pages == [9]


def test_twitter_fetch_tweet_replies_combines_tweet_detail_and_search(monkeypatch: pytest.MonkeyPatch) -> None:
    """When TweetDetail succeeds, SearchTimeline is ALSO called and results are combined with dedup."""
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "abc123"
    scraper._search_hash = "def456"

    # TweetDetail returns replies A and B
    detail_payload = {
        "data": {
            "threaded_conversation_with_injections_v2": {
                "instructions": [
                    {
                        "type": "TimelineAddEntries",
                        "entries": [
                            {
                                "entryId": "conversationthread-A",
                                "content": {
                                    "items": [
                                        {
                                            "item": {
                                                "itemContent": {
                                                    "tweet_results": {
                                                        "result": {
                                                            "__typename": "Tweet",
                                                            "rest_id": "A",
                                                            "core": {
                                                                "user_results": {
                                                                    "result": {
                                                                        "legacy": {
                                                                            "screen_name": "userA",
                                                                            "name": "User A",
                                                                            "verified": False,
                                                                        },
                                                                        "is_blue_verified": False,
                                                                    }
                                                                }
                                                            },
                                                            "legacy": {
                                                                "id_str": "A",
                                                                "full_text": "reply A",
                                                                "created_at": "Mon Jan 01 00:00:00 +0000 2024",
                                                                "favorite_count": 1,
                                                                "retweet_count": 0,
                                                                "reply_count": 0,
                                                                "quote_count": 0,
                                                                "in_reply_to_status_id_str": "root-1",
                                                                "entities": {"hashtags": [], "user_mentions": []},
                                                            },
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    ],
                                },
                            },
                            {
                                "entryId": "conversationthread-B",
                                "content": {
                                    "items": [
                                        {
                                            "item": {
                                                "itemContent": {
                                                    "tweet_results": {
                                                        "result": {
                                                            "__typename": "Tweet",
                                                            "rest_id": "B",
                                                            "core": {
                                                                "user_results": {
                                                                    "result": {
                                                                        "legacy": {
                                                                            "screen_name": "userB",
                                                                            "name": "User B",
                                                                            "verified": False,
                                                                        },
                                                                        "is_blue_verified": False,
                                                                    }
                                                                }
                                                            },
                                                            "legacy": {
                                                                "id_str": "B",
                                                                "full_text": "reply B",
                                                                "created_at": "Mon Jan 01 00:00:00 +0000 2024",
                                                                "favorite_count": 2,
                                                                "retweet_count": 0,
                                                                "reply_count": 0,
                                                                "quote_count": 0,
                                                                "in_reply_to_status_id_str": "root-1",
                                                                "entities": {"hashtags": [], "user_mentions": []},
                                                            },
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    ],
                                },
                            },
                        ],
                    }
                ]
            }
        }
    }

    def _fake_get(url: str, **_: object) -> _FakeResponse:
        return _FakeResponse(status_code=200, payload=detail_payload)

    # SearchTimeline returns B (overlap) and C (new)
    search_reply_b = SimpleNamespace(tweet_id="B")
    search_reply_c = SimpleNamespace(tweet_id="C")
    search_called = []

    def _fake_search(**kwargs):
        search_called.append(True)
        return [search_reply_b, search_reply_c]

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(scraper, "_fetch_tweet_replies_via_search", _fake_search)

    replies = scraper.fetch_tweet_replies("root-1", delay=0)

    # SearchTimeline was called even though TweetDetail succeeded
    assert len(search_called) == 1

    # Combined and deduplicated: A from detail, B from detail (not duplicated), C from search
    reply_ids = [r.tweet_id for r in replies]
    assert "A" in reply_ids
    assert "B" in reply_ids
    assert "C" in reply_ids
    assert len(reply_ids) == 3  # no duplicates


def test_twitter_fetch_tweet_replies_preserves_detail_results_when_search_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When SearchTimeline raises an exception, TweetDetail results are preserved."""
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    scraper._detail_hash = "abc123"
    scraper._search_hash = "def456"

    detail_payload = {
        "data": {
            "threaded_conversation_with_injections_v2": {
                "instructions": [
                    {
                        "type": "TimelineAddEntries",
                        "entries": [
                            {
                                "entryId": "conversationthread-A",
                                "content": {
                                    "items": [
                                        {
                                            "item": {
                                                "itemContent": {
                                                    "tweet_results": {
                                                        "result": {
                                                            "__typename": "Tweet",
                                                            "rest_id": "A",
                                                            "core": {
                                                                "user_results": {
                                                                    "result": {
                                                                        "legacy": {
                                                                            "screen_name": "userA",
                                                                            "name": "User A",
                                                                            "verified": False,
                                                                        },
                                                                        "is_blue_verified": False,
                                                                    }
                                                                }
                                                            },
                                                            "legacy": {
                                                                "id_str": "A",
                                                                "full_text": "reply A",
                                                                "created_at": "Mon Jan 01 00:00:00 +0000 2024",
                                                                "favorite_count": 1,
                                                                "retweet_count": 0,
                                                                "reply_count": 0,
                                                                "quote_count": 0,
                                                                "in_reply_to_status_id_str": "root-1",
                                                                "entities": {"hashtags": [], "user_mentions": []},
                                                            },
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    ],
                                },
                            },
                            {
                                "entryId": "conversationthread-B",
                                "content": {
                                    "items": [
                                        {
                                            "item": {
                                                "itemContent": {
                                                    "tweet_results": {
                                                        "result": {
                                                            "__typename": "Tweet",
                                                            "rest_id": "B",
                                                            "core": {
                                                                "user_results": {
                                                                    "result": {
                                                                        "legacy": {
                                                                            "screen_name": "userB",
                                                                            "name": "User B",
                                                                            "verified": False,
                                                                        },
                                                                        "is_blue_verified": False,
                                                                    }
                                                                }
                                                            },
                                                            "legacy": {
                                                                "id_str": "B",
                                                                "full_text": "reply B",
                                                                "created_at": "Mon Jan 01 00:00:00 +0000 2024",
                                                                "favorite_count": 2,
                                                                "retweet_count": 0,
                                                                "reply_count": 0,
                                                                "quote_count": 0,
                                                                "in_reply_to_status_id_str": "root-1",
                                                                "entities": {"hashtags": [], "user_mentions": []},
                                                            },
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    ],
                                },
                            },
                        ],
                    }
                ]
            }
        }
    }

    def _fake_get(url: str, **_: object) -> _FakeResponse:
        return _FakeResponse(status_code=200, payload=detail_payload)

    def _fake_search_raises(**kwargs):
        raise RuntimeError("SearchTimeline unavailable")

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper.session, "get", _fake_get)
    monkeypatch.setattr(scraper, "_fetch_tweet_replies_via_search", _fake_search_raises)

    replies = scraper.fetch_tweet_replies("root-1", delay=0)

    # TweetDetail results preserved despite SearchTimeline failure
    reply_ids = [r.tweet_id for r in replies]
    assert "A" in reply_ids
    assert "B" in reply_ids
    assert len(reply_ids) == 2


def test_twitter_fetch_tweet_quotes_passes_max_pages_to_search_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TwitterScraper(cookies={"ct0": "csrf-token"})
    search_pages: list[int] = []

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_fetch_tweet_quotes_via_search",
        lambda **kwargs: search_pages.append(int(kwargs["max_pages"])) or [],
    )
    monkeypatch.setattr(scraper, "_fetch_quotes_via_tweet_detail", lambda **_kwargs: [])
    monkeypatch.setattr(scraper, "_fetch_tweet_quotes_via_playwright", lambda **_kwargs: [])
    monkeypatch.setattr(scraper, "_twikit_credentials", None)

    quotes = scraper.fetch_tweet_quotes("1956000357282406729", delay=0.0, max_pages=27)
    assert quotes == []
    assert search_pages == [27]


def test_twitter_search_tweets_via_twikit_keeps_partial_results_on_later_page_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TwitterScraper(twikit_credentials={"auth_token": "a", "ct0": "b"})

    class _FakeCursor(list):
        async def next(self):
            raise RuntimeError("429 rate limited")

    class _FakeTwikitClient:
        def __init__(self, *_args, **_kwargs) -> None:
            pass

        def set_cookies(self, _cookies: dict[str, str]) -> None:
            return None

        async def search_tweet(self, _query: str, _mode: str, count: int = 20):
            assert count == 20
            return _FakeCursor([SimpleNamespace(id="r1")])

    monkeypatch.setitem(sys.modules, "twikit", SimpleNamespace(Client=_FakeTwikitClient))
    raw_results = scraper._search_tweets_via_twikit(query="conversation_id:123", max_pages=5, delay=0.0)  # noqa: SLF001
    assert len(raw_results) == 1
    assert str(getattr(raw_results[0], "id", "")) == "r1"
    assert scraper._last_twikit_search_error == "rate_limited"  # noqa: SLF001


def test_instagram_parse_post_node_populates_media_urls_and_thumbnail() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="bravotv")
    node = {
        "id": "179999",
        "shortcode": "ABC123",
        "taken_at_timestamp": 1735689600,
        "edge_media_to_caption": {"edges": [{"node": {"text": "Caption"}}]},
        "edge_liked_by": {"count": 11},
        "edge_media_to_comment": {"count": 3},
        "display_url": "https://example.com/ig-primary.jpg",
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001
    assert parsed.media_urls == ["https://example.com/ig-primary.jpg"]
    assert parsed.thumbnail_url == "https://example.com/ig-primary.jpg"


def test_instagram_parse_post_node_handles_null_carousel_media() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="bravotv")
    node = {
        "id": "180000",
        "shortcode": "DEF456",
        "taken_at_timestamp": 1735689600,
        "edge_media_to_caption": {"edges": [{"node": {"text": "Caption"}}]},
        "edge_liked_by": {"count": 3},
        "edge_media_to_comment": {"count": 1},
        "carousel_media": None,
        "edge_sidecar_to_children": None,
        "display_url": "https://example.com/ig-fallback.jpg",
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001
    assert parsed.media_urls == ["https://example.com/ig-fallback.jpg"]
    assert parsed.thumbnail_url == "https://example.com/ig-fallback.jpg"


def test_instagram_parse_post_node_supports_actor_style_payload_and_normalizes_metadata() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="fallback-user")
    node = {
        "id": "3706348645359165044",
        "shortCode": "DNvmHS0Yh50",
        "type": "Video",
        "productType": "clips",
        "timestamp": "2025-08-24T16:00:37.000Z",
        "caption": "Stream next day on @DisneyPlus and @hulu.",
        "hashtags": ["TheLastRhinosANewHope"],
        "mentions": ["DisneyPlus", "hulu."],
        "taggedUsers": [
            {"username": "natgeo"},
            {"username": "natgeoanimals"},
        ],
        "coauthorProducers": [
            {"username": "amivitale"},
            {"username": "natgeoanimals"},
        ],
        "likesCount": 44193,
        "commentsCount": 187,
        "videoViewCount": 528654,
        "ownerUsername": "natgeotv",
        "displayUrl": "https://example.com/cover.jpg",
        "videoUrl": "https://example.com/video.mp4",
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001
    assert parsed.shortcode == "DNvmHS0Yh50"
    assert parsed.post_type == "reel"
    assert parsed.likes == 44193
    assert parsed.comments == 187
    assert parsed.video_views == 528654
    assert parsed.username == "natgeotv"
    assert parsed.media_urls == ["https://example.com/video.mp4"]
    assert parsed.thumbnail_url == "https://example.com/cover.jpg"
    assert parsed.hashtags == ["TheLastRhinosANewHope"]
    assert parsed.mentions == ["@DisneyPlus", "@hulu"]
    assert parsed.profile_tags == ["natgeo", "natgeoanimals"]
    assert parsed.collaborators == ["amivitale", "natgeoanimals"]


def test_instagram_parse_post_node_preserves_xdt_queryable_fields() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="fallback-user")
    node = {
        "id": "3885259576224942959_61503085324",
        "pk": "3885259576224942959",
        "code": "DXrNv_lEotv",
        "media_type": 1,
        "taken_at": 1777379165,
        "user": {
            "id": "61503085324",
            "pk": "61503085324",
            "username": "jographicss",
            "full_name": "joseph",
            "is_verified": False,
            "profile_pic_url": "https://cdn.test/avatar-small.jpg",
            "hd_profile_pic_url_info": {"url": "https://cdn.test/avatar-hd.jpg"},
        },
        "caption": {
            "pk": "18072449729658081",
            "text": "commissions are open! #commission",
            "has_translation": False,
        },
        "caption_is_edited": False,
        "like_count": 3,
        "comment_count": 1,
        "original_width": 1440,
        "original_height": 1800,
        "image_versions2": {"candidates": [{"url": "https://cdn.test/post.jpg", "height": 1800, "width": 1440}]},
        "usertags": {"in": [{"user": {"username": "hroien", "id": "43137384920"}}]},
        "coauthor_producers": [{"username": "hroien", "id": "43137384920"}],
        "location": {"id": "1916295438661954", "name": "Cranberry Marsh"},
        "comments_disabled": False,
        "like_and_view_counts_disabled": True,
        "commenting_disabled_for_viewer": False,
        "is_paid_partnership": False,
        "isAdvertisement": False,
        "can_viewer_reshare": True,
        "has_audio": False,
        "media_repost_count": 2,
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001

    assert parsed.shortcode == "DXrNv_lEotv"
    assert parsed.source_post_id == "3885259576224942959"
    assert parsed.pk == "3885259576224942959"
    assert parsed.username == "jographicss"
    assert parsed.owner_user_id == "61503085324"
    assert parsed.owner_username == "jographicss"
    assert parsed.owner_profile_pic_url_hd == "https://cdn.test/avatar-hd.jpg"
    assert parsed.caption == "commissions are open! #commission"
    assert parsed.caption_id == "18072449729658081"
    assert parsed.caption_is_edited is False
    assert parsed.caption_has_translation is False
    assert parsed.location_id == "1916295438661954"
    assert parsed.location_name == "Cranberry Marsh"
    assert parsed.location_raw == {"id": "1916295438661954", "name": "Cranberry Marsh"}
    assert parsed.original_width == 1440
    assert parsed.original_height == 1800
    assert parsed.comments_disabled is False
    assert parsed.like_and_view_counts_disabled is True
    assert parsed.commenting_disabled_for_viewer is False
    assert parsed.is_paid_partnership is False
    assert parsed.is_advertisement is False
    assert parsed.can_viewer_reshare is True
    assert parsed.has_audio is False
    assert parsed.media_repost_count == 2
    assert parsed.media_urls == ["https://cdn.test/post.jpg"]
    assert parsed.thumbnail_url == "https://cdn.test/post.jpg"
    assert parsed.profile_tags == ["hroien"]
    assert parsed.collaborators == ["hroien"]


def test_instagram_parse_post_node_keeps_camel_reshare_count_separate_from_reposts() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="fallback-user")
    node = {
        "id": "3885259576224942999_61503085324",
        "pk": "3885259576224942999",
        "code": "DXrRepost",
        "media_type": 1,
        "taken_at": 1777379165,
        "user": {"pk": "61503085324", "username": "jographicss"},
        "caption": {"text": "non-snake share alias"},
        "like_count": 3,
        "comment_count": 1,
        "image_versions2": {"candidates": [{"url": "https://cdn.test/repost.jpg", "height": 1800, "width": 1440}]},
        "reshareCount": "9",
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001

    assert parsed.media_repost_count is None
    assert normalize_instagram_post(node).share_count == 9


def test_instagram_parse_post_node_keeps_one_source_url_for_single_image_with_mixed_variants() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="bravotv")
    node = {
        "id": "180001",
        "shortcode": "MIXED01",
        "taken_at_timestamp": 1735689600,
        "media_type": 1,
        "edge_media_to_caption": {"edges": [{"node": {"text": "Caption"}}]},
        "image_versions2": {"candidates": [{"url": "https://example.com/rest-primary.jpg"}]},
        "display_url": "https://example.com/graphql-display.jpg",
        "displayUrl": "https://example.com/actor-display.jpg",
        "images": [{"url": "https://example.com/legacy-image.jpg"}],
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001

    assert parsed.post_type == "image"
    assert parsed.media_urls == ["https://example.com/rest-primary.jpg"]
    assert parsed.thumbnail_url == "https://example.com/rest-primary.jpg"


def test_instagram_parse_post_node_preserves_per_slide_urls_for_carousel_posts() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="bravotv")
    node = {
        "id": "180002",
        "shortcode": "CARO01",
        "taken_at_timestamp": 1735689600,
        "type": "carousel",
        "carousel_media": [
            {
                "image_versions2": {"candidates": [{"url": "https://example.com/slide-1.jpg"}]},
            },
            {
                "video_versions": [{"url": "https://example.com/slide-2.mp4"}],
                "image_versions2": {"candidates": [{"url": "https://example.com/slide-2-cover.jpg"}]},
            },
        ],
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001

    assert parsed.post_type == "carousel"
    assert parsed.media_urls == [
        "https://example.com/slide-1.jpg",
        "https://example.com/slide-2.mp4",
    ]
    assert parsed.thumbnail_url == "https://example.com/slide-1.jpg"


def test_instagram_parse_post_node_extracts_compact_reel_plays_and_reel_url() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="fallback-user")
    node = {
        "id": "3706348645359165044",
        "shortCode": "DNvmHS0Yh50",
        "type": "Video",
        "productType": "clips",
        "timestamp": "2025-08-24T16:00:37.000Z",
        "caption": "Stream next day",
        "likesCount": 10,
        "commentsCount": 2,
        "play_count": "13.7K",
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001
    assert parsed.post_type == "reel"
    assert parsed.video_play_count == 13_700
    assert parsed.video_views_observed is None
    assert parsed.video_views_source is None
    assert parsed.url == "https://www.instagram.com/reel/DNvmHS0Yh50/"


def test_instagram_parse_post_node_extracts_nested_gallery_view_metric() -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="fallback-user")
    node = {
        "id": "3706348645359165044",
        "shortCode": "DNvmHS0Yh50",
        "type": "Video",
        "productType": "clips",
        "timestamp": "2025-08-24T16:00:37.000Z",
        "caption": "Stream next day",
        "likesCount": 10,
        "commentsCount": 2,
        "clips_metadata": {
            "view_count": 2151,
        },
    }

    parsed = scraper._parse_post_node(node, config)  # noqa: SLF001
    assert parsed.video_views == 2151
    assert parsed.video_views_observed == 2151
    assert parsed.video_views_source == "node.clips_metadata.view_count"
    assert normalize_instagram_post(node).video_view_count == 2151
    metrics = metric_observations(node, observed_at="2026-11-30T00:00:00Z")
    assert metrics["views"]["source"] == "clips_metadata.view_count"


def test_instagram_fetch_post_info_falls_back_to_permalink_media_item_on_html(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})
    node = {"id": "media-1", "video_view_count": 312}

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(
        scraper,
        "_get",
        lambda *_args, **_kwargs: _FakeResponse(
            status_code=200,
            payload={},
            headers={"content-type": "text/html"},
            text="<html>challenge</html>",
        ),
    )
    monkeypatch.setattr(
        "trr_backend.socials.instagram.permalink_metadata.fetch_permalink_media_item",
        lambda *_args, **_kwargs: node,
    )

    payload = scraper.fetch_post_info("DNvmHS0Yh50", delay=0)
    assert payload == {"items": [node]}
    assert scraper.last_post_info_fetch_reason == "fallback_permalink_media_item"


def test_instagram_parse_comment_supports_actor_style_payload_with_nested_replies() -> None:
    scraper = InstagramScraper(cookies={})
    comment_payload = {
        "id": "17949788698583607",
        "text": "Imagine scrolling to find the end of these comments! 😂",
        "ownerUsername": "gabriel2005120",
        "ownerFullName": "Gabriel Viewer",
        "ownerProfilePicUrl": "https://scontent.example/profile.jpg",
        "ownerProfilePicUrlHd": "https://scontent.example/profile_pic_url_hd.jpg",
        "timestamp": "2021-11-19T13:54:13.000Z",
        "likesCount": 12,
        "repliesCount": 1,
        "media_urls": ["https://scontent.example/comment.gif"],
        "replies": [
            {
                "id": "17891234567890123",
                "text": "@gabriel2005120 right? It never ends 😅",
                "ownerUsername": "maria_adventures",
                "ownerFullName": "Maria Adventures",
                "ownerProfilePicUrl": "https://scontent.example/reply-profile.jpg",
                "ownerProfilePicUrlHd": "https://scontent.example/reply-profile-hd.jpg",
                "timestamp": "2021-11-19T14:02:45.000Z",
                "likesCount": 3,
                "repliesCount": 0,
                "replies": [],
            }
        ],
    }

    parsed = scraper._parse_comment(  # noqa: SLF001
        comment_payload,
        "DNvmHS0Yh50",
        "https://www.instagram.com/p/DNvmHS0Yh50/",
    )
    assert parsed.comment_id == "17949788698583607"
    assert parsed.username == "gabriel2005120"
    assert parsed.likes == 12
    assert parsed.reply_count == 1
    assert parsed.reply_depth == 0
    assert parsed.media_urls == ["https://scontent.example/comment.gif"]
    assert parsed.owner_full_name == "Gabriel Viewer"
    assert parsed.owner_profile_pic_url == "https://scontent.example/profile_pic_url_hd.jpg"
    assert parsed.owner_profile_pic_url_hd == "https://scontent.example/profile_pic_url_hd.jpg"
    assert len(parsed.replies) == 1
    reply = parsed.replies[0]
    assert reply.is_reply is True
    assert reply.parent_comment_id == parsed.comment_id
    assert reply.reply_depth == 1
    assert reply.comment_id == "17891234567890123"
    assert reply.username == "maria_adventures"
    assert reply.owner_full_name == "Maria Adventures"
    assert reply.owner_profile_pic_url == "https://scontent.example/reply-profile-hd.jpg"
    assert reply.owner_profile_pic_url_hd == "https://scontent.example/reply-profile-hd.jpg"
    assert reply.likes == 3


def test_instagram_parse_comment_synthetic_comment_media_payload_extracts_urls() -> None:
    scraper = InstagramScraper(cookies={})
    comment_payload = {
        # Synthetic fixture: representative comment-media shapes seen across actor/API payload families.
        "id": "17900000000000001",
        "text": "media comment",
        "owner": {
            "id": "1001",
            "username": "media_owner",
            "full_name": "Media Owner",
            "profilePicUrl": "https://scontent.example/s96x96/avatar-source.jpg",
            "hd_profile_pic_url_info": {"url": "https://scontent.example/profile_pic_hd_1080.jpg"},
        },
        "timestamp": 1735689600,
        "likes": "7",
        "reply_count": 1,
        "commentMedia": {
            "image_versions2": {
                "candidates": [
                    {"url": "https://scontent.example/comment-image-1080.jpg"},
                    {"url": "https://scontent.example/comment-image-640.jpg"},
                ]
            }
        },
        "attachments": [
            {"videoUrl": "https://scontent.example/comment-video.mp4"},
            {"mediaUrl": "https://scontent.example/comment-sticker.webp"},
        ],
        "hostedMediaUrls": ["https://cdn.example/comment-image-1080.jpg"],
        "child_comments": [
            {
                "pk": "17900000000000002",
                "text": "nested reply",
                "user": {
                    "pk": "2002",
                    "username": "reply_owner",
                    "fullName": "Reply Owner",
                    "profilePicUrlHd": "https://scontent.example/reply-hd.jpg",
                },
                "created_at": 1735689700,
                "comment_like_count": 2,
            }
        ],
    }

    parsed = scraper._parse_comment(  # noqa: SLF001
        comment_payload,
        "COMMENTMEDIA",
        "https://www.instagram.com/p/COMMENTMEDIA/",
    )

    assert parsed.comment_id == "17900000000000001"
    assert parsed.username == "media_owner"
    assert parsed.user_id == "1001"
    assert parsed.owner_full_name == "Media Owner"
    assert parsed.owner_profile_pic_url == "https://scontent.example/profile_pic_hd_1080.jpg"
    assert parsed.owner_profile_pic_url_hd == "https://scontent.example/profile_pic_hd_1080.jpg"
    assert parsed.created_at == 1735689600
    assert parsed.likes == 7
    assert parsed.reply_count == 1
    assert parsed.reply_depth == 0
    assert parsed.media_urls == [
        "https://scontent.example/comment-image-1080.jpg",
        "https://scontent.example/comment-video.mp4",
        "https://scontent.example/comment-sticker.webp",
    ]
    assert parsed.hosted_media_urls == ["https://cdn.example/comment-image-1080.jpg"]

    reply = parsed.replies[0]
    assert reply.is_reply is True
    assert reply.parent_comment_id == parsed.comment_id
    assert reply.reply_depth == 1
    assert reply.username == "reply_owner"
    assert reply.user_id == "2002"
    assert reply.owner_full_name == "Reply Owner"
    assert reply.owner_profile_pic_url == "https://scontent.example/reply-hd.jpg"
    assert reply.owner_profile_pic_url_hd == "https://scontent.example/reply-hd.jpg"
    assert reply.created_at == 1735689700
    assert reply.likes == 2


def test_instagram_parse_comment_extracts_sticker_gift_and_giphy_media_shapes() -> None:
    scraper = InstagramScraper(cookies={})
    comment_payload = {
        "pk": "17900000000000003",
        "text": "",
        "user": {"pk": "3003", "username": "visual_commenter"},
        "created_at": 1735689800,
        "sticker": {
            "image_versions2": {
                "candidates": [
                    {"url": "https://scontent.example/sticker-1080.webp"},
                ]
            }
        },
        "gift": {
            "media": {
                "uri": "https://scontent.example/gift-image.webp",
            }
        },
        "giphy_media_info": {
            "images": {
                "original": {"url": "https://media.giphy.example/original.gif"},
                "fixed_height": {"webp": "https://media.giphy.example/fixed-height.webp"},
            }
        },
    }

    parsed = scraper.parse_comment(
        comment_payload,
        "COMMENTMEDIA",
        "https://www.instagram.com/p/COMMENTMEDIA/",
    )

    assert parsed.media_urls == [
        "https://scontent.example/sticker-1080.webp",
        "https://scontent.example/gift-image.webp",
        "https://media.giphy.example/original.gif",
        "https://media.giphy.example/fixed-height.webp",
    ]


def test_instagram_scrape_graphql_backfills_owner_avatar_from_profile_payload(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})
    config = InstagramScrapeConfig(
        username="bravotv",
        date_start=datetime(2026, 1, 1, tzinfo=UTC),
        date_end=datetime(2026, 1, 31, tzinfo=UTC),
    )
    post = SimpleNamespace(
        shortcode="ABC123",
        date_time="2026-01-02 12:00:00",
        owner_profile_pic_url=None,
        owner_detail=None,
        post_type="reel",
        likes=0,
    )

    monkeypatch.setattr(scraper, "fetch_posts_graphql", lambda *args, **kwargs: {"data": {"ok": True}})
    monkeypatch.setattr(
        scraper,
        "_iter_posts_from_graphql",
        lambda data: iter([({"id": "1"}, {"has_next_page": False, "end_cursor": None})]),
    )
    monkeypatch.setattr(scraper, "_extract_timestamp", lambda node: int(datetime(2026, 1, 2, tzinfo=UTC).timestamp()))
    monkeypatch.setattr(scraper, "_extract_caption", lambda node: "Bravo clip")
    monkeypatch.setattr(scraper, "_parse_post_node", lambda node, cfg: post)
    monkeypatch.setattr(
        scraper,
        "fetch_profile_info",
        lambda username, delay, **kwargs: {
            "data": {"user": {"profile_pic_url_hd": "https://images.test/instagram-profile-hd.jpg"}}
        },
    )

    posts = scraper._scrape_graphql(config)  # noqa: SLF001

    assert len(posts) == 1
    assert cast(Any, posts[0]).owner_profile_pic_url == "https://images.test/instagram-profile-hd.jpg"
    assert scraper.last_retrieval_meta["profile_avatar_backfilled_posts"] == 1


def test_instagram_fetch_comments_paginates_with_headload_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})
    seen_params: list[dict[str, str]] = []

    responses = [
        _FakeResponse(
            status_code=200,
            payload={
                "comments": [{"pk": "c1", "text": "one", "user": {}, "child_comment_count": 0}],
                "has_more_comments": False,
                "has_more_headload_comments": True,
                "next_min_id": "cursor-1",
            },
            headers={"content-type": "application/json"},
        ),
        _FakeResponse(
            status_code=200,
            payload={
                "comments": [{"pk": "c2", "text": "two", "user": {}, "child_comment_count": 0}],
                "has_more_comments": False,
                "has_more_headload_comments": False,
            },
            headers={"content-type": "application/json"},
        ),
    ]

    def _fake_get(url: str, params: dict | None = None, **_: object) -> _FakeResponse:
        seen_params.append(dict(params or {}))
        return responses.pop(0)

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(scraper, "_get", _fake_get)
    monkeypatch.setattr(
        scraper,
        "_parse_comment",
        lambda data, *args, **kwargs: SimpleNamespace(
            comment_id=str(data.get("pk", "")),
            reply_count=0,
            replies=[],
        ),
    )

    comments = scraper.fetch_comments("ABC123", fetch_replies=False, delay=0)
    assert len(comments) == 2
    assert len(seen_params) == 2
    assert seen_params[0].get("sort_order") == "recent"
    assert seen_params[1].get("sort_order") == "recent"
    assert seen_params[1].get("min_id") == "cursor-1"


def test_instagram_fetch_comments_resets_sticky_auth_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})
    scraper.comments_auth_failed = True

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(
        scraper,
        "_get",
        lambda *_args, **_kwargs: _FakeResponse(
            status_code=200,
            payload={"status": "ok", "comments": [], "has_more_comments": False},
            headers={"content-type": "application/json"},
        ),
    )

    comments = scraper.fetch_comments("ABC123", fetch_replies=False, delay=0)
    assert comments == []
    assert scraper.comments_auth_failed is False


def test_instagram_fetch_comments_sets_invalid_shortcode_reason() -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})

    comments = scraper.fetch_comments("not-valid!!!", fetch_replies=False, delay=0)
    assert comments == []
    assert scraper.last_comment_fetch_reason == "invalid_shortcode"
    assert scraper.comments_auth_failed is False


def test_instagram_fetch_comments_sets_api_status_fail_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(
        scraper,
        "_get",
        lambda *_args, **_kwargs: _FakeResponse(
            status_code=200,
            payload={"status": "fail", "message": "login required"},
            headers={"content-type": "application/json"},
        ),
    )

    comments = scraper.fetch_comments("ABC123", fetch_replies=False, delay=0)
    assert comments == []
    assert scraper.last_comment_fetch_reason == "api_status_fail"
    assert scraper.comments_auth_failed is True


def test_instagram_fetch_comment_replies_sets_api_status_fail_reason(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)
    monkeypatch.setattr(
        scraper,
        "_get",
        lambda *_args, **_kwargs: _FakeResponse(
            status_code=200,
            payload={"status": "fail", "message": "challenge required"},
            headers={"content-type": "application/json"},
        ),
    )
    replies = scraper._fetch_comment_replies("123", "comment-1", "ABC123", "https://www.instagram.com/p/ABC123/", 0)  # noqa: SLF001
    assert replies == []
    assert scraper.last_comment_fetch_reason == "api_status_fail"
    assert scraper.comments_auth_failed is True


def test_instagram_fetch_comments_handles_request_error_without_response_object(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})

    monkeypatch.setattr(scraper, "_rate_limit", lambda delay, **_kw: None)

    def _raise_request_error(*_args, **_kwargs):
        raise requests.RequestException("timeout")

    monkeypatch.setattr(scraper, "_get", _raise_request_error)
    comments = scraper.fetch_comments("ABC123", fetch_replies=False, delay=0)
    assert comments == []
    assert scraper.last_comment_fetch_reason == "request_error"


def test_instagram_rate_limit_uses_lock_for_concurrent_updates(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})
    start_gate = threading.Barrier(4)
    errors: list[BaseException] = []

    monkeypatch.setattr(time, "sleep", lambda _seconds: None)

    def _worker() -> None:
        try:
            start_gate.wait()
            scraper._rate_limit(0.01)  # noqa: SLF001
            scraper._track_response_status(200)  # noqa: SLF001
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=_worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    assert scraper._request_count == 4  # noqa: SLF001
    assert scraper._consecutive_success == 4  # noqa: SLF001


def test_instagram_rate_limit_non_fast_mode_uses_gentler_ramp(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "ok"})
    observed_sleeps: list[float] = []

    monkeypatch.setattr(time, "sleep", lambda seconds: observed_sleeps.append(seconds))

    scraper._request_count = 1  # noqa: SLF001
    scraper._consecutive_success = 0  # noqa: SLF001
    scraper._rate_limit(2.0)  # noqa: SLF001

    scraper._request_count = 1  # noqa: SLF001
    scraper._consecutive_success = 25  # noqa: SLF001
    scraper._rate_limit(2.0)  # noqa: SLF001

    assert observed_sleeps == [1.5, 1.0]


def test_tiktok_parse_post_item_populates_media_urls_and_thumbnail() -> None:
    scraper = TikTokScraper()
    config = TikTokScrapeConfig(username="bravotv")
    item = {
        "id": "12345",
        "createTime": 1735689600,
        "desc": "#RHOSLC sneak peek",
        "author": {"uniqueId": "bravotv", "nickname": "Bravo TV"},
        "stats": {"diggCount": 1, "commentCount": 2, "shareCount": 3, "playCount": 4, "collectCount": 5},
        "music": {"title": "song", "authorName": "artist"},
        "video": {
            "playAddr": "https://example.com/play.mp4",
            "downloadAddr": "https://example.com/download.mp4",
            "cover": "https://example.com/cover.jpg",
            "dynamicCover": "https://example.com/dynamic.gif",
            "duration": 30,
        },
    }

    parsed = scraper._parse_post_item(item, config)  # noqa: SLF001
    assert parsed.media_urls[0] == "https://example.com/play.mp4"
    assert parsed.thumbnail_url == "https://example.com/cover.jpg"
    assert parsed.saves == 5


def test_tiktok_parse_post_item_supports_actor_style_payload() -> None:
    scraper = TikTokScraper()
    config = TikTokScrapeConfig(username="bravotv")
    item = {
        "id": "7553309587378539831",
        "text": "Unexpected prank#funny#prank#fyp @hulu.",
        "createTimeISO": "2025-09-23T15:39:30.000Z",
        "authorMeta": {"name": "chunniuc", "nickName": "chunniuc"},
        "musicMeta": {"musicName": "original sound", "musicAuthor": "chunniuc"},
        "webVideoUrl": "https://www.tiktok.com/@chunniuc/video/7553309587378539831",
        "mediaUrls": ["https://cdn.example.com/video.mp4"],
        "videoMeta": {
            "duration": 70,
            "coverUrl": "https://cdn.example.com/cover.jpg",
        },
        "diggCount": 1500000,
        "commentCount": 17300,
        "shareCount": 94900,
        "playCount": 147200000,
        "statsV2": {"collectCount": "471"},
        "hashtags": [{"name": "funny"}, {"name": "fyp"}],
        "mentions": ["@hulu.", {"name": "DisneyPlus"}],
        "detailedMentions": [{"uniqueId": "hulu."}],
    }

    parsed = scraper._parse_post_item(item, config)  # noqa: SLF001

    assert parsed.video_id == "7553309587378539831"
    assert parsed.create_time == int(datetime(2025, 9, 23, 15, 39, 30, tzinfo=UTC).timestamp())
    assert parsed.username == "chunniuc"
    assert parsed.author_nickname == "chunniuc"
    assert parsed.likes == 1500000
    assert parsed.comments == 17300
    assert parsed.shares == 94900
    assert parsed.saves == 471
    assert parsed.views == 147200000
    assert parsed.url == "https://www.tiktok.com/@chunniuc/video/7553309587378539831"


def test_tiktok_scrape_backfills_post_avatar_from_user_detail(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper(cookies={})
    config = TikTokScrapeConfig(
        username="bravotv",
        date_start=datetime(2025, 1, 1, tzinfo=UTC),
        date_end=datetime(2027, 1, 1, tzinfo=UTC),
    )

    monkeypatch.setattr(
        scraper,
        "fetch_user_detail",
        lambda username, delay=0, **_kw: {
            "userInfo": {
                "user": {
                    "secUid": "sec-1",
                    "nickname": "Bravo",
                    "avatarLarger": "https://images.test/tiktok-profile-avatar.jpg",
                }
            }
        },
    )
    monkeypatch.setattr(
        scraper,
        "fetch_posts",
        lambda username, sec_uid, cursor=0, delay=0, **_kw: {
            "itemList": [
                {
                    "id": "vid-1",
                    "createTime": 1735689600,
                    "desc": "#RHOSLC clip",
                    "author": {"uniqueId": "bravotv", "nickname": "Bravo"},
                    "stats": {"diggCount": 1, "commentCount": 2, "shareCount": 3, "playCount": 4},
                    "music": {"title": "song", "authorName": "artist"},
                    "video": {"playAddr": "https://example.com/play.mp4", "cover": "https://example.com/cover.jpg"},
                    "hasMore": False,
                }
            ],
            "hasMore": False,
            "cursor": 0,
        },
    )
    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: False)

    posts = scraper.scrape(config)

    assert len(posts) == 1
    assert posts[0].user_avatar_url == "https://images.test/tiktok-profile-avatar.jpg"


def test_tiktok_parse_post_item_coerces_metric_suffixes_and_commas() -> None:
    scraper = TikTokScraper()
    config = TikTokScrapeConfig(
        username="bravotv",
        date_start=datetime(2026, 1, 1),
        date_end=datetime(2026, 1, 2),
    )
    item = {
        "id": "123",
        "createTime": 1735689600,
        "desc": "metric post",
        "stats": {
            "diggCount": "1,234",
            "commentCount": "2.5K",
            "shareCount": "3M",
            "collectCount": "",
            "playCount": None,
        },
        "statsV2": {"collectCount": "4.2K", "playCount": "7B"},
        "author": {"uniqueId": "bravotv"},
    }

    post = scraper._parse_post_item(item, config)  # noqa: SLF001
    assert post.likes == 1234
    assert post.comments == 2500
    assert post.shares == 3_000_000
    assert post.saves == 4200
    assert post.views == 7_000_000_000


def test_tiktok_parse_comment_supports_actor_style_payload_with_nested_replies() -> None:
    scraper = TikTokScraper()
    data = {
        "text": (
            "Bella poarch -67.3M "
            "https://p16-comment-sign-useast8.tiktokcdn-us.com/tos-useast8-i-bwwwqb46tv-tx2/e891a80352d444a3bcc9d34957e5373c~tplv-jj85edgx6n-image-origin.jpeg"
        ),
        "diggCount": 246,
        "replyCommentTotal": 3,
        "createTimeISO": "2024-08-06T11:21:16.000Z",
        "uniqueId": "rizqirxq",
        "uid": "6904063862041396225",
        "cid": "7399984975553086214",
        "parentId": "7399984975553086000",
        "awemeId": "6862153058223197445",
        "commentLanguage": "es",
        "isAuthorLiked": False,
        "avatarThumbnail": "https://cdn.example.com/avatar.jpg",
        "videoWebUrl": "https://www.tiktok.com/@bellapoarch/video/6862153058223197445",
        "user": {
            "id": "7175984693090419717",
            "username": "21billie_eilish",
            "url": "https://www.tiktok.com/@21billie_eilish",
            "bio": "Billiestan for ever",
            "avatarUrl": "https://p16-sign-va.tiktokcdn.com/tos-maliva-avt-0068/example.webp",
            "region": "CO",
            "language": "es",
        },
        "replies": [
            {
                "id": "7399984975553086215",
                "text": "reply",
                "diggCount": 3,
                "createTimeISO": "2024-08-06T11:25:00.000Z",
                "uniqueId": "reply_user",
                "uid": "6904063862041396226",
                "replies": [],
            }
        ],
    }

    parsed = scraper._parse_comment(data, video_id="", post_url="")  # noqa: SLF001

    assert parsed.comment_id == "7399984975553086214"
    assert parsed.username == "rizqirxq"
    assert parsed.user_id == "6904063862041396225"
    assert parsed.likes == 246
    assert parsed.reply_count == 3
    assert parsed.video_id == "6862153058223197445"
    assert parsed.post_url == "https://www.tiktok.com/@bellapoarch/video/6862153058223197445"
    assert parsed.avatar_thumbnail_url == "https://cdn.example.com/avatar.jpg"
    assert parsed.comment_language == "es"
    assert parsed.is_author_liked is False
    assert parsed.aweme_id == "6862153058223197445"
    assert parsed.parent_source_comment_id == "7399984975553086000"
    assert parsed.user_url == "https://www.tiktok.com/@21billie_eilish"
    assert parsed.user_bio == "Billiestan for ever"
    assert parsed.user_avatar_url == "https://p16-sign-va.tiktokcdn.com/tos-maliva-avt-0068/example.webp"
    assert parsed.user_region == "CO"
    assert parsed.user_language == "es"
    assert parsed.media_urls == [
        "https://p16-comment-sign-useast8.tiktokcdn-us.com/tos-useast8-i-bwwwqb46tv-tx2/e891a80352d444a3bcc9d34957e5373c~tplv-jj85edgx6n-image-origin.jpeg"
    ]
    assert parsed.created_at == int(datetime(2024, 8, 6, 11, 21, 16, tzinfo=UTC).timestamp())
    assert len(parsed.replies) == 1
    assert parsed.replies[0].is_reply is True
    assert parsed.replies[0].parent_comment_id == "7399984975553086214"
    assert parsed.replies[0].comment_id == "7399984975553086215"


def test_tiktok_parse_comment_falls_back_to_profile_url_from_username() -> None:
    scraper = TikTokScraper()
    data = {
        "text": "hello",
        "cid": "comment-1",
        "createTimeISO": "2024-08-06T11:21:16.000Z",
        "user": {
            "uniqueId": "fallback_user",
            "avatarThumb": "https://cdn.example.com/fallback-avatar.jpg",
        },
    }

    parsed = scraper._parse_comment(data, video_id="vid-1", post_url="https://www.tiktok.com/@bravotv/video/vid-1")  # noqa: SLF001

    assert parsed.username == "fallback_user"
    assert parsed.user_url == "https://www.tiktok.com/@fallback_user"
    assert parsed.user_avatar_url == "https://cdn.example.com/fallback-avatar.jpg"


def test_tiktok_parse_ytdlp_metadata_populates_thumbnail_from_metadata() -> None:
    scraper = TikTokScraper()
    config = TikTokScrapeConfig(username="bravotv")
    metadata = {
        "id": "9999",
        "title": "Clip",
        "timestamp": 1735689600,
        "uploader": "bravotv",
        "url": "https://example.com/video.mp4",
        "collect_count": 12,
        "thumbnail": "https://example.com/thumb-main.jpg",
        "thumbnails": [{"url": "https://example.com/thumb-alt.jpg"}],
    }

    parsed = scraper._parse_ytdlp_metadata(metadata, config)  # noqa: SLF001
    assert parsed.media_urls[0] == "https://example.com/video.mp4"
    assert parsed.thumbnail_url == "https://example.com/thumb-main.jpg"
    assert parsed.saves == 12


def test_tiktok_ytdlp_fallback_treats_naive_bounds_as_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()
    config = TikTokScrapeConfig(
        username="bravotv",
        hashtags=["RHOSLC"],
        date_start=datetime(2026, 1, 1),
        date_end=datetime(2026, 1, 2),
    )

    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: True)
    monkeypatch.setattr(scraper, "_find_ytdlp_cookie_file", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_parse_ytdlp_metadata",
        lambda data, _config: SimpleNamespace(
            video_id=str(data.get("id") or ""),
            date_time="2026-01-01 02:00:00",
            views=0,
        ),
    )
    monkeypatch.setattr(
        "trr_backend.socials.tiktok.scraper.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(
            returncode=0,
            stdout="\n".join(
                [
                    json.dumps(
                        {
                            "id": "in-range",
                            "timestamp": int(datetime(2026, 1, 1, 2, 0, tzinfo=UTC).timestamp()),
                            "title": "#RHOSLC clip",
                        }
                    ),
                    json.dumps(
                        {
                            "id": "before-range",
                            "timestamp": int(datetime(2025, 12, 31, 23, 0, tzinfo=UTC).timestamp()),
                            "title": "#RHOSLC clip",
                        }
                    ),
                ]
            ),
            stderr="",
        ),
    )

    posts = scraper._scrape_via_ytdlp(config)  # noqa: SLF001

    assert [post.video_id for post in posts] == ["in-range"]


def test_tiktok_ytdlp_fallback_clamps_future_naive_start_date(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()
    future_start = datetime.now(tz=UTC).replace(tzinfo=None) + timedelta(days=30)
    config = TikTokScrapeConfig(
        username="bravotv",
        hashtags=["RHOSLC"],
        date_start=future_start,
        date_end=future_start + timedelta(days=1),
    )

    captured_cmd: list[str] = []

    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: True)
    monkeypatch.setattr(scraper, "_find_ytdlp_cookie_file", lambda: None)
    monkeypatch.setattr(
        "trr_backend.socials.tiktok.scraper.subprocess.run",
        lambda cmd, **kwargs: captured_cmd.extend(cmd) or SimpleNamespace(returncode=0, stdout="", stderr=""),
    )

    assert scraper._scrape_via_ytdlp(config) == []  # noqa: SLF001
    assert captured_cmd[captured_cmd.index("--playlist-end") + 1] == "500"


def test_tiktok_ytdlp_fallback_treats_naive_end_date_as_utc(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper()
    config = TikTokScrapeConfig(
        username="bravotv",
        hashtags=["RHOSLC"],
        date_start=datetime(2025, 12, 31),
        date_end=datetime(2026, 1, 2),
    )

    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: True)
    monkeypatch.setattr(scraper, "_find_ytdlp_cookie_file", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_parse_ytdlp_metadata",
        lambda data, _config: SimpleNamespace(
            video_id=str(data.get("id") or ""),
            date_time="2026-01-01 23:00:00",
            views=0,
        ),
    )
    monkeypatch.setattr(
        "trr_backend.socials.tiktok.scraper.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(
            returncode=0,
            stdout="\n".join(
                [
                    json.dumps(
                        {
                            "id": "in-range",
                            "timestamp": int(datetime(2026, 1, 1, 23, 0, tzinfo=UTC).timestamp()),
                            "title": "#RHOSLC clip",
                        }
                    ),
                    json.dumps(
                        {
                            "id": "after-range",
                            "timestamp": int(datetime(2026, 1, 2, 2, 0, tzinfo=UTC).timestamp()),
                            "title": "#RHOSLC clip",
                        }
                    ),
                ]
            ),
            stderr="",
        ),
    )

    posts = scraper._scrape_via_ytdlp(config)  # noqa: SLF001

    assert [post.video_id for post in posts] == ["in-range"]


def test_tiktok_naive_bounds_are_utc_in_config_date_range() -> None:
    config = TikTokScrapeConfig(
        username="bravotv",
        date_start=datetime(2026, 1, 1),
        date_end=datetime(2026, 1, 2),
    )

    in_range_ts = int(datetime(2026, 1, 1, 2, 0, tzinfo=UTC).timestamp())
    before_range_ts = int(datetime(2025, 12, 31, 23, 0, tzinfo=UTC).timestamp())
    after_range_ts = int(datetime(2026, 1, 2, 2, 0, tzinfo=UTC).timestamp())

    assert config.is_in_date_range(in_range_ts) is True
    assert config.is_in_date_range(before_range_ts) is None
    assert config.is_in_date_range(after_range_ts) is False


def test_instagram_scrape_emits_progress_callback(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={})
    config = InstagramScrapeConfig(username="bravotv")
    events: list[dict[str, int | str]] = []
    monkeypatch.setattr(scraper, "_try_auto_refresh_cookies", lambda: {"refreshed": False})
    monkeypatch.setattr(scraper, "_try_interactive_login", lambda: {"refreshed": False})

    monkeypatch.setattr(
        scraper,
        "fetch_profile_info",
        lambda username, delay=0, **_kw: {
            "data": {
                "user": {
                    "edge_owner_to_timeline_media": {
                        "edges": [{"node": {"shortcode": "abc", "taken_at_timestamp": 1735689600}}],
                        "page_info": {"has_next_page": False},
                    }
                }
            }
        },
    )
    monkeypatch.setattr(
        scraper,
        "_parse_post_node",
        lambda node, cfg: SimpleNamespace(shortcode="abc", date_time="2026-01-01"),
    )

    scraper.scrape(config, progress_cb=lambda payload: events.append(payload))

    assert events
    assert events[-1]["phase"] == "scrape_profile_page"
    assert int(events[-1]["pages_scanned"]) == 1


def test_instagram_graphql_progress_cancellation_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    class _CancelledProgressError(RuntimeError):
        error_code = "shared_account_posts_cancelled"
        error_class = "SharedAccountStageCancelled"
        runtime_metadata = {"cancelled": True}

    scraper = InstagramScraper(cookies={"sessionid": "cookie"})
    config = InstagramScrapeConfig(username="bravotv")
    call_cursors: list[str | None] = []

    monkeypatch.setattr(scraper, "fetch_profile_info", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(
        scraper,
        "_parse_post_node",
        lambda node, cfg: SimpleNamespace(shortcode="cancelled", date_time="2026-01-01"),
    )

    def _fake_fetch_posts_graphql(username: str, cursor: str | None = None, delay: float = 2.0, **_kw: object) -> dict:
        del username, delay
        call_cursors.append(cursor)
        return {
            "data": {
                "xdt_api__v1__feed__user_timeline_graphql_connection": {
                    "edges": [
                        {
                            "node": {
                                "shortcode": "cancelled",
                                "taken_at_timestamp": 1767225600,
                                "edge_media_to_caption": {"edges": [{"node": {"text": "post"}}]},
                            }
                        }
                    ],
                    "page_info": {"has_next_page": True, "end_cursor": "cursor-1"},
                }
            }
        }

    monkeypatch.setattr(scraper, "fetch_posts_graphql", _fake_fetch_posts_graphql)

    def _raise_cancelled(_payload: dict[str, object]) -> None:
        raise _CancelledProgressError()

    with pytest.raises(_CancelledProgressError):
        scraper._scrape_graphql(config, progress_cb=_raise_cancelled)  # noqa: SLF001

    assert call_cursors == [None]


def test_instagram_graphql_stops_after_consecutive_no_match_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = InstagramScraper(cookies={"sessionid": "cookie"})
    config = InstagramScrapeConfig(
        username="bravotv",
        hashtags=["rhoslc"],
        date_start=datetime(2024, 1, 1),
        date_end=datetime(2026, 1, 1),
        no_match_page_limit=2,
    )
    call_cursors: list[str | None] = []

    page_payloads = [
        {
            "data": {
                "xdt_api__v1__feed__user_timeline_graphql_connection": {
                    "edges": [
                        {
                            "node": {
                                "shortcode": "A1",
                                "taken_at_timestamp": 1735689600,
                                "edge_media_to_caption": {"edges": [{"node": {"text": "generic post"}}]},
                            }
                        }
                    ],
                    "page_info": {"has_next_page": True, "end_cursor": "cursor-1"},
                }
            }
        },
        {
            "data": {
                "xdt_api__v1__feed__user_timeline_graphql_connection": {
                    "edges": [
                        {
                            "node": {
                                "shortcode": "A2",
                                "taken_at_timestamp": 1735603200,
                                "edge_media_to_caption": {"edges": [{"node": {"text": "another generic post"}}]},
                            }
                        }
                    ],
                    "page_info": {"has_next_page": True, "end_cursor": "cursor-2"},
                }
            }
        },
        {
            "data": {
                "xdt_api__v1__feed__user_timeline_graphql_connection": {
                    "edges": [
                        {
                            "node": {
                                "shortcode": "A3",
                                "taken_at_timestamp": 1735516800,
                                "edge_media_to_caption": {"edges": [{"node": {"text": "would have matched later"}}]},
                            }
                        }
                    ],
                    "page_info": {"has_next_page": False, "end_cursor": None},
                }
            }
        },
    ]

    def _fake_fetch_posts_graphql(username: str, cursor: str | None = None, delay: float = 2.0, **_kw: object) -> dict:
        del username, delay
        call_cursors.append(cursor)
        return page_payloads[len(call_cursors) - 1]

    monkeypatch.setattr(scraper, "fetch_profile_info", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(scraper, "fetch_posts_graphql", _fake_fetch_posts_graphql)

    posts = scraper._scrape_graphql(config)  # noqa: SLF001

    assert posts == []
    assert call_cursors == [None, "cursor-1"]
    assert scraper.last_retrieval_meta.get("stop_reason") == "no_match_page_limit_reached"
    assert scraper.last_retrieval_meta.get("no_match_pages") == 2
    assert scraper.last_retrieval_meta.get("pages_scanned") == 2


def test_tiktok_scrape_emits_progress_callback(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper(cookies={})
    config = TikTokScrapeConfig(
        username="bravotv",
        date_start=datetime(2025, 1, 1),
        date_end=datetime(2027, 1, 1),
    )
    events: list[dict[str, int | str]] = []

    monkeypatch.setattr(
        scraper,
        "fetch_user_detail",
        lambda username, delay=0, **_kw: {"userInfo": {"user": {"secUid": "sec-1", "nickname": "Bravo"}}},
    )
    monkeypatch.setattr(
        scraper,
        "fetch_posts",
        lambda username, sec_uid, cursor=0, delay=0, **_kw: {
            "itemList": [{"id": "vid-1", "createTime": 1735689600, "desc": "clip"}],
            "hasMore": False,
            "cursor": 0,
        },
    )
    monkeypatch.setattr(
        scraper,
        "_parse_post_item",
        lambda item, cfg: SimpleNamespace(
            video_id="vid-1",
            date_time="2026-01-01",
            views=100,
            thumbnail_url=None,
            url=f"https://www.tiktok.com/@bravotv/video/{item.get('id', 'vid-1')}",
        ),
    )
    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: False)

    scraper.scrape(config, progress_cb=lambda payload: events.append(payload))

    assert any(event.get("phase") == "scrape_api_page" for event in events)
    assert any(int(event.get("pages_scanned") or 0) >= 1 for event in events)


def test_tiktok_scrape_skips_items_without_valid_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper(cookies={})
    config = TikTokScrapeConfig(
        username="bravotv",
        date_start=datetime(2025, 1, 1, tzinfo=UTC),
        date_end=datetime(2027, 1, 1, tzinfo=UTC),
    )
    parsed_ids: list[str] = []

    monkeypatch.setattr(
        scraper,
        "fetch_user_detail",
        lambda username, delay=0, **_kw: {"userInfo": {"user": {"secUid": "sec-1", "nickname": "Bravo"}}},
    )
    monkeypatch.setattr(
        scraper,
        "fetch_posts",
        lambda username, sec_uid, cursor=0, delay=0, **_kw: {
            "itemList": [
                {
                    "url": "https://www.tiktok.com/@shaiie_foeva/video/7533731959172861206",
                    "error": "Post not found or private.",
                },
                {
                    "id": "vid-2",
                    "createTime": 1735689600,
                    "desc": "clip",
                },
            ],
            "hasMore": False,
            "cursor": 0,
        },
    )

    def _fake_parse(item: dict, cfg: TikTokScrapeConfig) -> SimpleNamespace:
        del cfg
        parsed_ids.append(str(item.get("id") or ""))
        return SimpleNamespace(
            video_id=str(item.get("id") or ""),
            date_time="2026-01-01",
            views=100,
            thumbnail_url=None,
            url=f"https://www.tiktok.com/@bravotv/video/{item.get('id', '')}",
        )

    monkeypatch.setattr(scraper, "_parse_post_item", _fake_parse)
    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: False)

    posts = scraper.scrape(config)

    assert parsed_ids == ["vid-2"]
    assert [post.video_id for post in posts] == ["vid-2"]


def test_tiktok_default_ytdlp_mode_skips_direct_preflight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TikTokScraper(cookies={"sessionid": "token"})
    config = TikTokScrapeConfig(
        username="bravotv",
        date_start=datetime(2025, 1, 1, tzinfo=UTC),
        date_end=datetime(2027, 1, 1, tzinfo=UTC),
    )
    calls = {"fetch_user_detail": 0, "fetch_posts": 0}

    def _fake_fetch_user_detail(username: str, delay: float = 0) -> None:
        del username, delay
        calls["fetch_user_detail"] += 1
        return None

    monkeypatch.setattr(scraper, "fetch_user_detail", _fake_fetch_user_detail)
    monkeypatch.setattr(
        scraper,
        "_fetch_profile_html",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("html")),
    )
    monkeypatch.setattr(
        scraper,
        "fetch_posts",
        lambda *args, **kwargs: calls.__setitem__("fetch_posts", calls["fetch_posts"] + 1) or None,
    )
    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: True)
    monkeypatch.setattr(
        scraper,
        "_scrape_via_ytdlp",
        lambda cfg, **_kwargs: (
            scraper.__dict__.__setitem__(
                "last_retrieval_meta",
                {
                    "retrieval_mode": "ytdlp",
                    "posts_checked": 1_200,
                    "videos_scanned": 1_200,
                    "pages_scanned": 0,
                },
            )
            or [
                SimpleNamespace(
                    video_id="vid-1",
                    date_time="2026-01-01 00:00:00",
                    create_time=int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()),
                    description="clip",
                    hashtags=[],
                    mentions=[],
                    likes=1,
                    comments=2,
                    shares=3,
                    saves=4,
                    views=5,
                    url="https://www.tiktok.com/@bravotv/video/vid-1",
                    username="bravotv",
                    author_nickname="Bravo",
                    duration=10,
                    music_title="song",
                    music_author="artist",
                    user_avatar_url=None,
                    thumbnail_url=None,
                )
            ]
        ),
    )

    posts = scraper.scrape(config)

    assert [post.video_id for post in posts] == ["vid-1"]
    assert calls["fetch_user_detail"] == 0
    assert calls["fetch_posts"] == 0
    assert scraper.last_retrieval_meta["retrieval_mode"] == "ytdlp"
    assert scraper.last_retrieval_meta["posts_checked"] == 1_200
    assert scraper.last_retrieval_meta["videos_scanned"] == 1_200
    assert scraper.last_retrieval_meta["profile_enrichment_status"] == "skipped"


def test_tiktok_auto_mode_is_ytdlp_alias_without_direct_fallbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TikTokScraper(cookies={"sessionid": "token"})
    config = TikTokScrapeConfig(username="bravotv", scrape_mode="auto", ytdlp_max_videos_hint=10_100)

    ytdlp_calls = {"count": 0}

    def _fake_scrape_via_ytdlp(_config, **_kwargs):
        assert _kwargs["max_videos_hint"] == 10_100
        assert _kwargs["max_posts_hint"] == 10_100
        del _config
        ytdlp_calls["count"] += 1
        return [
            SimpleNamespace(
                video_id="vid-1",
                date_time="2026-01-01 00:00:00",
                create_time=int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()),
                description="clip",
                hashtags=[],
                mentions=[],
                likes=1,
                comments=2,
                shares=3,
                saves=4,
                views=5,
                url="https://www.tiktok.com/@bravotv/video/vid-1",
                username="bravotv",
                author_nickname="Bravo",
                duration=10,
                music_title="song",
                music_author="artist",
                user_avatar_url=None,
                thumbnail_url=None,
            )
        ]

    monkeypatch.setattr(scraper, "_scrape_api", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("api")))
    monkeypatch.setattr(
        scraper,
        "_scrape_browser_intercept",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("browser_intercept")),
    )
    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: True)
    monkeypatch.setattr(scraper, "_scrape_via_ytdlp", _fake_scrape_via_ytdlp)

    posts = scraper.scrape(config)

    assert [post.video_id for post in posts] == ["vid-1"]
    assert ytdlp_calls["count"] == 1
    assert scraper.last_retrieval_meta["profile_enrichment_status"] == "skipped"


def test_tiktok_scraper_does_not_build_http_client_for_default_ytdlp_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    build_calls: list[dict[str, object]] = []

    def _fake_build_http_client(
        client_name: str | None = None,
        *,
        retry_total: int = 3,
        backoff_factor: float = 1.5,
        proxy_url: str | None = None,
        impersonate: str | None = None,
    ) -> SimpleNamespace:
        build_calls.append(
            {
                "client_name": client_name,
                "retry_total": retry_total,
                "backoff_factor": backoff_factor,
                "proxy_url": proxy_url,
                "impersonate": impersonate,
            }
        )
        return SimpleNamespace(
            client_name="requests",
            impersonate=impersonate,
            proxy_label=None,
            get=lambda *a, **k: {},
        )

    monkeypatch.setattr(tiktok_scraper_module, "build_tiktok_http_client", _fake_build_http_client)

    scraper = TikTokScraper(cookies={"sessionid": "token"})
    monkeypatch.setattr(
        scraper,
        "_scrape_via_ytdlp",
        lambda _config, **_kwargs: [
            SimpleNamespace(
                video_id="vid-1",
                date_time="2026-01-01 00:00:00",
                create_time=int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()),
                description="clip",
                hashtags=[],
                mentions=[],
                likes=1,
                comments=2,
                shares=3,
                saves=4,
                views=5,
                url="https://www.tiktok.com/@bravotv/video/vid-1",
                username="bravotv",
                author_nickname="Bravo",
                duration=10,
                music_title="song",
                music_author="artist",
                user_avatar_url=None,
                thumbnail_url=None,
            )
        ],
    )

    posts = scraper.scrape(TikTokScrapeConfig(username="bravotv"))

    assert [post.video_id for post in posts] == ["vid-1"]
    assert build_calls == []


def test_tiktok_auto_mode_is_ytdlp_alias_only(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper(cookies={"sessionid": "token"})

    monkeypatch.setattr(scraper, "_scrape_api", lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("api")))
    monkeypatch.setattr(
        scraper,
        "_scrape_browser_intercept",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("browser_intercept")),
    )
    monkeypatch.setattr(
        scraper,
        "_scrape_via_ytdlp",
        lambda _config, **_kwargs: (
            scraper.__dict__.__setitem__(
                "last_retrieval_meta",
                {
                    "retrieval_mode": "ytdlp",
                    "http_client": "yt_dlp",
                    "fallback_chain": ["yt_dlp"],
                },
            )
            or [
                SimpleNamespace(
                    video_id="vid-1",
                    date_time="2026-01-01 00:00:00",
                    create_time=int(datetime(2026, 1, 1, tzinfo=UTC).timestamp()),
                    description="clip",
                    hashtags=[],
                    mentions=[],
                    likes=1,
                    comments=2,
                    shares=3,
                    saves=4,
                    views=5,
                    url="https://www.tiktok.com/@bravotv/video/vid-1",
                    username="bravotv",
                    author_nickname="Bravo",
                    duration=10,
                    music_title="song",
                    music_author="artist",
                    user_avatar_url=None,
                    thumbnail_url=None,
                )
            ]
        ),
    )

    posts = scraper.scrape(TikTokScrapeConfig(username="bravotv", scrape_mode="auto"))

    assert [post.video_id for post in posts] == ["vid-1"]
    assert scraper.last_retrieval_meta["retrieval_mode"] == "ytdlp"
    assert scraper.last_retrieval_meta["fallback_chain"] == ["yt_dlp"]


def test_tiktok_primary_ytdlp_metadata_is_first_class(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TikTokScraper(cookies={"sessionid": "token"})
    config = TikTokScrapeConfig(
        username="bravotv",
        hashtags=["RHOBH"],
        date_start=datetime(2026, 3, 31),
        date_end=datetime(2026, 4, 10),
        scrape_mode="ytdlp",
    )

    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: True)
    monkeypatch.setattr(scraper, "_find_ytdlp_cookie_file", lambda: "/tmp/tiktok-cookies.txt")
    monkeypatch.setattr(
        scraper,
        "_parse_ytdlp_metadata",
        lambda data, _config: SimpleNamespace(
            video_id=str(data.get("id") or ""),
            date_time="2026-04-02 00:00:00",
            create_time=int(datetime(2026, 4, 2, tzinfo=UTC).timestamp()),
            description=str(data.get("title") or ""),
            hashtags=["RHOBH"],
            mentions=[],
            likes=1,
            comments=2,
            shares=3,
            saves=4,
            views=5,
            url="https://www.tiktok.com/@bravotv/video/vid-1",
            username="bravotv",
            author_nickname="Bravo",
            duration=10,
            music_title="song",
            music_author="artist",
            user_avatar_url=None,
            thumbnail_url=None,
        ),
    )
    monkeypatch.setattr(
        "trr_backend.socials.tiktok.scraper.subprocess.run",
        lambda *args, **kwargs: SimpleNamespace(
            returncode=0,
            stdout=json.dumps(
                {
                    "id": "vid-1",
                    "timestamp": int(datetime(2026, 4, 2, tzinfo=UTC).timestamp()),
                    "title": "#RHOBH clip",
                }
            ),
            stderr="",
        ),
    )

    posts = scraper.scrape(config)

    assert [post.video_id for post in posts] == ["vid-1"]
    assert scraper.last_retrieval_meta["retrieval_mode"] == "ytdlp"
    assert scraper.last_retrieval_meta["http_client"] == "yt_dlp"
    assert scraper.last_retrieval_meta["fallback_chain"] == ["yt_dlp"]
    assert scraper.last_retrieval_meta["proxy_enabled"] is False
    assert scraper.last_retrieval_meta["proxy_label"] is None
    assert scraper.last_retrieval_meta["auth_mode"] == "ytdlp_cookies"
    assert scraper.last_retrieval_meta["ytdlp_cookie_file_present"] is True
    assert scraper.last_retrieval_meta["ytdlp_cookie_file_used"] is True
    assert scraper.last_retrieval_meta["stop_reason"] == "playlist_exhausted"


def test_tiktok_api_mode_zero_posts_sets_structured_failure_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TikTokScraper(cookies={"sessionid": "token"})

    monkeypatch.setattr(scraper, "fetch_user_detail", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(scraper, "_fetch_profile_html", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(scraper, "_has_ytdlp", lambda: False)

    posts = scraper.scrape(TikTokScrapeConfig(username="bravotv", scrape_mode="api"))

    assert posts == []
    assert scraper.last_retrieval_meta["retrieval_mode"] == "api"
    assert scraper.last_retrieval_meta["error_code"] == "api_zero_posts"
    assert scraper.last_retrieval_meta["stop_reason"] == "api_zero_posts"


def test_tiktok_direct_comment_api_is_on_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    # Logged-out comment fetching works (verified live 2026-10-27), so it is on by default.
    scraper = TikTokScraper(cookies={})
    monkeypatch.delenv("SOCIAL_TIKTOK_ENABLE_DIRECT_COMMENT_API_EXPERIMENT", raising=False)
    assert scraper._direct_comment_api_experiment_enabled() is True


def test_tiktok_fetch_comments_is_parked_only_when_explicitly_disabled(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    scraper = TikTokScraper(cookies={"sessionid": "token"})
    monkeypatch.setenv("SOCIAL_TIKTOK_ENABLE_DIRECT_COMMENT_API_EXPERIMENT", "false")

    with caplog.at_level("WARNING"):
        comments = scraper.fetch_comments("123", username="acct", fetch_replies=False, delay=0)

    assert comments == []
    assert scraper.last_comment_fetch_reason == "direct_api_parked"
    assert scraper.last_comment_fetch_meta == {
        "retrieval_mode": "direct_api_parked",
        "reason": "direct_api_parked",
    }
    assert "tiktok_comments_direct_api_parked" in caplog.text


def test_tiktok_fetch_comments_override_enables_direct_api_without_env_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TikTokScraper(
        cookies={"sessionid": "token"},
        direct_comment_api_enabled_override=True,
    )
    monkeypatch.delenv("SOCIAL_TIKTOK_ENABLE_DIRECT_COMMENT_API_EXPERIMENT", raising=False)

    monkeypatch.setattr(
        scraper.session,
        "get",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("override_active")),
    )

    with pytest.raises(RuntimeError, match="override_active"):
        scraper.fetch_comments("123", username="acct", fetch_replies=False, delay=0)


def test_tiktok_fetch_comments_override_disabled_keeps_direct_api_parked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TikTokScraper(
        cookies={"sessionid": "token"},
        direct_comment_api_enabled_override=False,
    )
    monkeypatch.setenv("SOCIAL_TIKTOK_ENABLE_DIRECT_COMMENT_API_EXPERIMENT", "1")

    comments = scraper.fetch_comments("123", username="acct", fetch_replies=False, delay=0)

    assert comments == []
    assert scraper.last_comment_fetch_reason == "direct_api_parked"
    assert scraper.last_comment_fetch_meta["reason"] == "direct_api_parked"


def test_twitter_scrape_emits_progress_callback(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "token"})
    events: list[dict[str, int | str]] = []

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_fetch_search",
        lambda query, cursor=None, delay=0, **_kw: {
            "data": {
                "search_by_raw_query": {
                    "search_timeline": {
                        "timeline": {
                            "instructions": [
                                {
                                    "type": "TimelineAddEntries",
                                    "entries": [
                                        {
                                            "entryId": "tweet-1",
                                            "content": {
                                                "itemContent": {
                                                    "tweet_results": {
                                                        "result": {
                                                            "legacy": {"id_str": "1", "text": "hello"},
                                                            "core": {
                                                                "user_results": {
                                                                    "result": {"legacy": {"screen_name": "bravo"}}
                                                                }
                                                            },
                                                        }
                                                    }
                                                }
                                            },
                                        }
                                    ],
                                }
                            ]
                        }
                    }
                }
            }
        },
    )
    monkeypatch.setattr(
        scraper,
        "_parse_tweet_result",
        lambda result, cfg: SimpleNamespace(
            tweet_id="1",
            username="bravo",
            date_time="2026-01-01",
            created_at=int(datetime(2026, 1, 1, 12, tzinfo=UTC).timestamp()),
            likes=1,
            retweets=0,
        ),
    )

    scraper.scrape(
        TwitterScrapeConfig(query="from:bravotv", date_start=datetime(2026, 1, 1), date_end=datetime(2026, 1, 2)),
        progress_cb=lambda payload: events.append(payload),
    )

    assert any(event.get("phase") == "scrape_graphql_page" for event in events)


def test_twitter_scrape_uses_graphql_first_for_from_query_without_ct0(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={}, twikit_credentials={"auth_token": "a", "ct0": "b"})
    calls = {"graphql": 0, "twikit": 0, "syndication": 0}
    created_at = int(datetime(2026, 1, 1, 12, 0, tzinfo=UTC).timestamp())

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_fetch_search",
        lambda *_args, **_kwargs: (
            calls.__setitem__("graphql", calls["graphql"] + 1)
            or {
                "data": {
                    "search_by_raw_query": {
                        "search_timeline": {
                            "timeline": {
                                "instructions": [
                                    {
                                        "type": "TimelineAddEntries",
                                        "entries": [
                                            {
                                                "entryId": "tweet-1",
                                                "content": {"itemContent": {"tweet_results": {"result": {"id": "1"}}}},
                                            }
                                        ],
                                    }
                                ]
                            }
                        }
                    }
                }
            }
        ),
    )
    monkeypatch.setattr(
        scraper,
        "_parse_tweet_result",
        lambda _result, _cfg: SimpleNamespace(
            tweet_id="1",
            created_at=created_at,
            username="bravo",
            date_time="2026-01-01 12:00:00",
            likes=1,
            retweets=0,
        ),
    )
    monkeypatch.setattr(
        scraper,
        "_scrape_via_twikit",
        lambda _cfg: calls.__setitem__("twikit", calls["twikit"] + 1) or [],
    )
    monkeypatch.setattr(
        scraper,
        "_scrape_syndication",
        lambda *_args, **_kwargs: calls.__setitem__("syndication", calls["syndication"] + 1) or [],
    )

    results = scraper.scrape(
        TwitterScrapeConfig(
            query="from:bravotv #RHOSLC",
            date_start=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            date_end=datetime(2026, 1, 2, 0, 0, tzinfo=UTC),
        )
    )

    assert calls["graphql"] == 1
    assert calls["twikit"] == 0
    assert calls["syndication"] == 0
    assert len(results) == 1
    assert scraper.last_retrieval_meta.get("retrieval_mode") == "graphql"
    assert scraper.last_retrieval_meta.get("fallback_triggered") is False


def test_twitter_scrape_from_query_falls_back_to_playwright_after_syndication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = TwitterScraper(cookies={"auth_token": "session", "ct0": "token"})
    created_at = int(datetime(2026, 1, 1, 12, 0, tzinfo=UTC).timestamp())
    calls = {"syndication": 0, "playwright": 0}

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_fetch_search",
        lambda *_args, **_kwargs: {
            "data": {
                "search_by_raw_query": {
                    "search_timeline": {
                        "timeline": {
                            "instructions": [
                                {
                                    "type": "TimelineAddEntries",
                                    "entries": [],
                                }
                            ]
                        }
                    }
                }
            }
        },
    )
    monkeypatch.setattr(
        scraper,
        "_scrape_syndication",
        lambda *_args, **_kwargs: calls.__setitem__("syndication", calls["syndication"] + 1) or [],
    )
    monkeypatch.setattr(
        scraper,
        "_fetch_search_via_playwright",
        lambda **_kwargs: (
            calls.__setitem__("playwright", calls["playwright"] + 1)
            or [
                Tweet(
                    tweet_id="1",
                    date_time="2026-01-01 12:00:00",
                    created_at=created_at,
                    text="hello",
                    hashtags=[],
                    mentions=[],
                    likes=1,
                    retweets=0,
                    replies=0,
                    quotes=0,
                    views=0,
                    url="https://x.com/BravoTV/status/1",
                    username="BravoTV",
                    display_name="BravoTV",
                    user_verified=False,
                    is_reply=False,
                    is_retweet=False,
                    is_quote=False,
                )
            ]
        ),
    )

    results = scraper.scrape(
        TwitterScrapeConfig(
            query="from:BravoTV",
            date_start=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            date_end=datetime(2026, 1, 2, 0, 0, tzinfo=UTC),
            max_pages=1,
        )
    )

    assert len(results) == 1
    assert calls["syndication"] == 0
    assert calls["playwright"] == 1
    assert scraper.last_retrieval_meta["retrieval_mode"] == "playwright"
    assert scraper.last_retrieval_meta["fallback_attempts"] == ["playwright"]


def test_twitter_scrape_clamps_results_to_requested_window(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = TwitterScraper(cookies={"ct0": "token"})
    in_window_ts = int(datetime(2026, 1, 2, 12, 0, tzinfo=UTC).timestamp())
    before_window_ts = int(datetime(2025, 12, 31, 23, 30, tzinfo=UTC).timestamp())
    after_window_ts = int(datetime(2026, 1, 8, 0, 30, tzinfo=UTC).timestamp())
    calls = {"count": 0}

    monkeypatch.setattr(scraper, "_ensure_auth", lambda: None)
    monkeypatch.setattr(
        scraper,
        "_fetch_search",
        lambda *_args, **_kwargs: (
            calls.__setitem__("count", calls["count"] + 1)
            or {
                "data": {
                    "search_by_raw_query": {
                        "search_timeline": {
                            "timeline": {
                                "instructions": [
                                    {
                                        "type": "TimelineAddEntries",
                                        "entries": [
                                            {
                                                "entryId": "tweet-before",
                                                "content": {
                                                    "itemContent": {"tweet_results": {"result": {"id": "before"}}}
                                                },
                                            },
                                            {
                                                "entryId": "tweet-in",
                                                "content": {"itemContent": {"tweet_results": {"result": {"id": "in"}}}},
                                            },
                                            {
                                                "entryId": "tweet-after",
                                                "content": {
                                                    "itemContent": {"tweet_results": {"result": {"id": "after"}}}
                                                },
                                            },
                                        ],
                                    }
                                ]
                            }
                        }
                    }
                }
            }
        ),
    )

    def _parse(result: dict[str, object], _cfg: TwitterScrapeConfig) -> SimpleNamespace:
        raw_id = str(result.get("id") or "")
        ts = {
            "before": before_window_ts,
            "in": in_window_ts,
            "after": after_window_ts,
        }[raw_id]
        return SimpleNamespace(
            tweet_id=raw_id,
            created_at=ts,
            username="bravo",
            date_time="2026-01-01 00:00:00",
            likes=1,
            retweets=0,
        )

    monkeypatch.setattr(scraper, "_parse_tweet_result", _parse)

    results = scraper.scrape(
        TwitterScrapeConfig(
            query="from:bravotv #RHOSLC",
            date_start=datetime(2026, 1, 1, 0, 0, tzinfo=UTC),
            date_end=datetime(2026, 1, 7, 23, 59, tzinfo=UTC),
        )
    )

    assert calls["count"] == 1
    assert [tweet.tweet_id for tweet in results] == ["in"]
    assert int(scraper.last_retrieval_meta.get("filtered_out_of_window") or 0) == 2


def test_youtube_scrape_emits_progress_callback(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = YouTubeScraper()
    events: list[dict[str, int | str]] = []

    monkeypatch.setattr(
        scraper,
        "fetch_channel_videos",
        lambda handle, delay=0, surface="videos", **_kw: {"contents": {}},
    )
    monkeypatch.setattr(scraper, "_process_video_data", lambda data, cfg, **kwargs: [])
    monkeypatch.setattr(scraper, "_extract_channel_continuation_token", lambda data: None)
    monkeypatch.setattr(
        scraper,
        "_scrape_channel_via_ytdlp",
        lambda *args, **kwargs: ([], {"used": False, "available": False, "posts_checked": 0, "matched_posts": 0}),
    )
    monkeypatch.setattr(scraper, "_search_via_ytdlp", lambda cfg, **kwargs: [])

    scraper.scrape(
        YouTubeScrapeConfig(channel_handle="bravo", keywords=["rhoslc"]),
        progress_cb=lambda payload: events.append(payload),
    )

    assert any(event.get("phase") == "scrape_initial_page" for event in events)


def test_youtube_scrape_keeps_paging_through_too_recent_no_hit_pages(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        date_start=datetime(2025, 10, 1, tzinfo=UTC),
        date_end=datetime(2025, 10, 7, tzinfo=UTC),
    )
    continuation_tokens = ["token-1", "token-2", "token-3", "token-4", "token-5", None]
    page_idx = 0

    monkeypatch.setattr(
        scraper,
        "fetch_channel_videos",
        lambda handle, delay=0, surface="videos", **_kw: {"contents": {}} if surface == "videos" else None,
    )
    monkeypatch.setattr(scraper, "_process_video_data", lambda data, cfg, **kwargs: [])
    monkeypatch.setattr(scraper, "_extract_channel_continuation_token", lambda data: "token-0")
    monkeypatch.setattr(scraper, "_fetch_continuation", lambda token, delay=0, **_kw: {"ok": True})

    def _fake_extract(_data: dict) -> tuple[list[dict], str | None]:
        nonlocal page_idx
        current = page_idx
        page_idx += 1
        return ([{"page_index": current}], continuation_tokens[current])

    def _fake_parse(renderer: dict, cfg: YouTubeScrapeConfig, **_kwargs) -> SimpleNamespace:
        del cfg
        idx = int(renderer.get("page_index") or 0)
        if idx < 5:
            ts = int(datetime(2025, 12, 1, tzinfo=UTC).timestamp())
            return SimpleNamespace(
                video_id=f"vid-too-recent-{idx}",
                title="Generic Bravo post",
                description="",
                published_at=ts,
                date_time="2025-12-01 00:00:00",
                published_text="",
            )
        ts = int(datetime(2025, 10, 2, tzinfo=UTC).timestamp())
        return SimpleNamespace(
            video_id="vid-in-range",
            title="Week 3 clip",
            description="",
            published_at=ts,
            date_time="2025-10-02 00:00:00",
            published_text="",
        )

    monkeypatch.setattr(scraper, "_extract_continuation_videos_and_token", _fake_extract)
    monkeypatch.setattr(scraper, "_parse_video_renderer", _fake_parse)

    videos = scraper.scrape(config)

    assert [video.video_id for video in videos] == ["vid-in-range"]
    assert int(scraper.last_retrieval_meta.get("continuation_pages") or 0) == 6
    assert int(scraper.last_retrieval_meta.get("pre_window_pages") or 0) == 0
    assert int(scraper.last_retrieval_meta.get("after_window_pages") or 0) == 5


def test_youtube_scrape_backfills_sparse_video_identity_fields_without_crashing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scraper = YouTubeScraper()
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        date_start=datetime(2025, 10, 1, tzinfo=UTC),
        date_end=datetime(2025, 10, 7, tzinfo=UTC),
    )

    monkeypatch.setattr(
        scraper,
        "fetch_channel_videos",
        lambda handle, delay=0, surface="videos", **_kw: {"contents": {}} if surface == "videos" else None,
    )
    monkeypatch.setattr(scraper, "_extract_channel_identity_from_data", lambda data, fallback: ("bravo", "UC123"))
    monkeypatch.setattr(scraper, "_extract_channel_title_from_data", lambda data: "Bravo")
    monkeypatch.setattr(scraper, "_extract_channel_avatar_from_data", lambda data: "https://images.test/avatar.jpg")
    monkeypatch.setattr(scraper, "_process_video_data", lambda data, cfg, **kwargs: [])
    monkeypatch.setattr(scraper, "_extract_channel_continuation_token", lambda data: "token-0")
    monkeypatch.setattr(
        scraper,
        "_fetch_continuation",
        lambda token, delay=0, **_kw: {"ok": True} if token == "token-0" else None,
    )
    monkeypatch.setattr(
        scraper,
        "_extract_continuation_videos_and_token",
        lambda data: ([{"page_index": 0}], None),
    )
    monkeypatch.setattr(
        scraper,
        "_parse_video_renderer",
        lambda renderer, cfg, **kwargs: SimpleNamespace(
            video_id="vid-in-range",
            title="Week 3 clip",
            description="",
            published_at=int(datetime(2025, 10, 2, tzinfo=UTC).timestamp()),
            date_time="2025-10-02 00:00:00",
            published_text="",
        ),
    )

    videos = scraper.scrape(config)

    assert [video.video_id for video in videos] == ["vid-in-range"]
    assert videos[0].channel_id == "UC123"
    assert videos[0].channel_title == "Bravo"
    assert videos[0].user_avatar_url == "https://images.test/avatar.jpg"


def test_youtube_scrape_stops_when_pre_window_cap_is_reached(monkeypatch: pytest.MonkeyPatch) -> None:
    scraper = YouTubeScraper()
    scraper.PRE_WINDOW_PAGE_CAP = 3
    config = YouTubeScrapeConfig(
        channel_handle="bravo",
        date_start=datetime(2025, 10, 1, tzinfo=UTC),
        date_end=datetime(2025, 10, 7, tzinfo=UTC),
    )
    continuation_tokens = ["token-1", "token-2", "token-3", "token-4", None]
    page_idx = 0

    monkeypatch.setattr(
        scraper,
        "fetch_channel_videos",
        lambda handle, delay=0, surface="videos", **_kw: {"contents": {}} if surface == "videos" else None,
    )
    monkeypatch.setattr(scraper, "_process_video_data", lambda data, cfg, **kwargs: [])
    monkeypatch.setattr(scraper, "_extract_channel_continuation_token", lambda data: "token-0")
    monkeypatch.setattr(scraper, "_fetch_continuation", lambda token, delay=0, **_kw: {"ok": True})

    def _fake_extract(_data: dict) -> tuple[list[dict], str | None]:
        nonlocal page_idx
        current = page_idx
        page_idx += 1
        return ([{"page_index": current}], continuation_tokens[current])

    def _fake_parse(renderer: dict, cfg: YouTubeScrapeConfig, **_kwargs) -> SimpleNamespace:
        del cfg
        ts = int(datetime(2025, 9, 1, tzinfo=UTC).timestamp())
        return SimpleNamespace(
            video_id=f"vid-too-recent-{renderer.get('page_index')}",
            title="Generic Bravo post",
            description="",
            published_at=ts,
            date_time="2025-09-01 00:00:00",
            published_text="",
        )

    monkeypatch.setattr(scraper, "_extract_continuation_videos_and_token", _fake_extract)
    monkeypatch.setattr(scraper, "_parse_video_renderer", _fake_parse)

    videos = scraper.scrape(config)

    assert videos == []
    assert int(scraper.last_retrieval_meta.get("pre_window_pages") or 0) == 3
    assert scraper.last_retrieval_meta.get("scan_capped_reason") == "pre_window_cap"
