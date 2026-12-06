from types import SimpleNamespace
from unittest.mock import Mock

from scripts.socials.instagram import public_relationships as public
from scripts.socials.instagram import relationships_worker as worker
from trr_backend.socials.instagram.request_client import InstagramRequestFailure


def _profile(account: str, description: str, profile_id: str = "123") -> str:
    return (
        f'<link rel="canonical" href="https://www.instagram.com/{account}/">'
        f'<meta content="{description}" property="og:description">'
        f'<script type="application/json">{{"id":"profilePage_{profile_id}","profile_id":"{profile_id}"}}</script>'
    )


def test_public_counts_bind_to_requested_account_and_never_round_for_completeness():
    html = _profile("alpha", "400K Followers, 1,204 Following, 12 Posts")
    assert public._profile_metadata(html, "beta") == (None, {})
    profile_id, counts = public._profile_metadata(html, "alpha")
    assert profile_id == "123"
    assert public._reported_count(counts["followers"]) is None
    assert public._reported_count(counts["following"]) == 1204


def test_public_list_pages_deduplicate_and_require_independent_total():
    client = Mock()
    client.get_json.side_effect = [
        {"users": [{"username": "Beta"}], "next_max_id": "next"},
        {"users": [{"username": "BETA"}, {"username": "gamma"}]},
    ]
    result = public._list_capture(
        client, "123", "following", max_pages=4, page_size=12, max_relationships=12, reported_count=2
    )
    assert result["usernames"] == ["beta", "gamma"]
    assert result["complete"] is True
    assert client.get_json.call_args.kwargs["params"]["max_id"] == "next"
    assert client.get_json.call_args.kwargs["cookies"] == {}


def test_anonymous_gate_stops_list_requests_and_retains_later_public_counts(monkeypatch):
    session = Mock()
    session.__enter__ = Mock(return_value=session)
    session.__exit__ = Mock(return_value=None)
    session.headers = {}
    session.get.side_effect = [
        SimpleNamespace(status_code=200, text=_profile("alpha", "6 Followers, 1 Following")),
        SimpleNamespace(status_code=200, text=_profile("beta", "8 Followers, 9 Following", profile_id="456")),
    ]
    monkeypatch.setattr(public.requests, "Session", lambda: session)
    client = Mock()
    client.get_json.side_effect = InstagramRequestFailure("unauthorized", status_code=401, retryable=False)
    monkeypatch.setattr(public, "InstagramRequestClient", lambda **_: client)

    captures = public.collect_public_lists(
        ["alpha", "beta"], ("following", "followers"), max_pages=5, page_size=12, max_relationships=25
    )

    assert session.trust_env is False
    assert client.get_json.call_count == 2
    assert captures["alpha"]["following"]["error"] == "authentication_required"
    assert captures["beta"]["following"]["reported_count"] == 9
    assert captures["beta"]["following"]["skipped_after"] == "authentication_required"
    assert worker.compare_accounts(["alpha", "beta"], captures)[0]["classification"] == "unverified"


def test_public_cli_does_not_load_authenticated_environment(monkeypatch, tmp_path):
    import json
    import sys

    destination = tmp_path / "capture.json"
    monkeypatch.setattr(sys, "argv", ["relationships_worker", "alpha", "--output", str(destination)])
    load_env = Mock(side_effect=AssertionError("public mode must not load credentials"))
    monkeypatch.setattr(worker, "load_env", load_env)
    monkeypatch.setattr(
        worker,
        "collect_public_lists",
        lambda *_a, **_kw: {"alpha": {"following": {"complete": False, "error": "authentication_required"}}},
    )
    assert worker.main() == 1
    assert json.loads(destination.read_text())["provider"] == "public"
    load_env.assert_not_called()
