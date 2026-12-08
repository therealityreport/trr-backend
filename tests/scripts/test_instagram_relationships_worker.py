from types import SimpleNamespace

import pytest

from scripts.socials.instagram import relationships_worker as worker
from trr_backend.socials.instagram import profile_stages
from trr_backend.socials.instagram.request_client import InstagramRequestFailure


@pytest.mark.parametrize("direction", ["followers", "following"])
def test_relationship_worker_reads_and_deduplicates_both_directions(monkeypatch, direction):
    requested = []
    responses = iter(
        [
            {"users": [{"username": "First"}], "next_max_id": "2"},
            {"users": [{"username": "FIRST"}, {"username": "second"}]},
        ]
    )

    def get_json(url, **kwargs):
        requested.append((url, kwargs["params"]))
        return next(responses)

    profile = {"data": {"user": {"id": "123", "follower_count": 2, "following_count": 2}}}
    scraper = SimpleNamespace(
        fetch_profile_page_content_graphql=lambda *_a, **_kw: profile,
        _get_profile_page_context_cache_entry=lambda _handle: {},
        _request_cookies=lambda: {},
        _get_headers=lambda _url: {},
        _request_client=SimpleNamespace(get_json=get_json),
        _get=None,
    )
    monkeypatch.setattr(profile_stages, "_instagram_profile_scraper", lambda *_a, **_kw: scraper)

    result = worker.collect_relationships(["subject"], [direction], {"max_pages": 3, "max_relationships": 10})

    assert [url for url, _ in requested] == [f"https://www.instagram.com/api/v1/friendships/123/{direction}/"] * 2
    assert requested[1][1]["max_id"] == "2"
    capture = result["accounts"]["subject"][direction]
    assert capture["usernames"] == ["first", "second"]
    assert capture["complete"] is True


def test_pair_comparison_uses_incoming_evidence_and_preserves_unknown_reverse():
    captures = {
        "a": {"following": {"complete": False, "usernames": ["b"]}},
        "b": {"followers": {"complete": True, "usernames": ["a", "c"]}},
        "c": {"followers": {"complete": True, "usernames": []}},
    }
    pairs = worker.compare_accounts(["a", "b", "c"], captures)
    assert pairs[0]["classification"] == "unverified"
    assert (pairs[0]["first_follows_second"], pairs[0]["second_follows_first"]) == (True, None)
    assert pairs[2]["classification"] == "one_way"
    assert (pairs[2]["first_follows_second"], pairs[2]["second_follows_first"]) == (False, True)


def test_rate_limit_stops_remaining_captures(monkeypatch):
    def rate_limit(**_kwargs):
        raise InstagramRequestFailure("rate_limited", status_code=429, retryable=True)

    monkeypatch.setattr(worker, "_fetch_instagram_relationship_rows", rate_limit)
    result = worker.collect_relationships(["a", "b"], ["following", "followers"], {})
    assert result["accounts"]["a"]["following"]["error"] == "rate_limited"
    assert result["accounts"]["b"]["followers"]["skipped_after"] == "rate_limited"
    assert result["pairs"][0]["classification"] == "unverified"


def _missing_profile(direction="following"):
    exc = RuntimeError("missing profile id")
    exc.error_code = f"instagram_{direction}_missing_profile_id"
    return exc


def test_repeated_profile_failures_stop_batch_before_any_success(monkeypatch):
    calls = []

    def fail(**kwargs):
        calls.append(kwargs["account_handle"])
        raise _missing_profile()

    monkeypatch.setattr(worker, "_fetch_instagram_relationship_rows", fail)
    result = worker.collect_relationships(["a", "b", "c", "d"], ["following"], {})
    assert calls == ["a", "b"]
    assert result["accounts"]["c"]["following"]["skipped_after"] == "profile_lookup_failing_check_saved_session"


def test_single_missing_profile_after_success_does_not_stop_batch(monkeypatch):
    calls = []
    meta = {"profile_id": "1", "profile_following_count": 0, "pages_fetched": 1, "has_more": False}

    def fetch(**kwargs):
        calls.append(kwargs["account_handle"])
        if kwargs["account_handle"] in {"b", "c"}:
            raise _missing_profile()
        return [], meta | {"source_is_complete": True}

    monkeypatch.setattr(worker, "_fetch_instagram_relationship_rows", fetch)
    worker.collect_relationships(["a", "b", "c", "d"], ["following"], {})
    assert calls == ["a", "b", "c", "d"]


def test_known_profile_payload_skips_signed_in_profile_lookup(monkeypatch):
    def unexpected(*_a, **_kw):
        raise AssertionError("profile lookup must be skipped")

    scraper = SimpleNamespace(
        fetch_profile_page_content_graphql=unexpected,
        fetch_profile_info=unexpected,
        _get_profile_page_context_cache_entry=lambda _handle: {},
        _request_cookies=lambda: {},
        _get_headers=lambda _url: {},
        _request_client=SimpleNamespace(get_json=lambda url, **_kw: {"users": [{"username": "x"}]}),
        _get=None,
    )
    monkeypatch.setattr(profile_stages, "_instagram_profile_scraper", lambda *_a, **_kw: scraper)
    reader = lambda account: {"data": {"user": {"id": "77", "following_count": 1}}}  # noqa: E731
    result = worker.collect_relationships(["subject"], ["following"], {"max_pages": 1}, profile_reader=reader)
    capture = result["accounts"]["subject"]["following"]
    assert (capture["profile_id"], capture["reported_count"], capture["complete"]) == ("77", 1, True)
