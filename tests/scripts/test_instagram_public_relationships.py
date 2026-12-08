import json
import sys
from unittest.mock import Mock

import pytest
import requests

from scripts.socials.instagram import public_relationships as public
from scripts.socials.instagram import relationships_worker as worker
from scripts.socials.instagram.relationship_checkpoint import RelationshipProgress, open_checkpoint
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
        {"users": [{"username": "Beta", "followed_by": "alpha", "pk": 9007199254740993}], "next_max_id": "next"},
        {"users": [{"username": "BETA"}, {"username": "gamma", "username_scrape": "ALPHA", "type": "Following"}]},
    ]
    result = public._list_capture(
        client,
        "alpha",
        "following",
        RelationshipProgress("123", reported_count=2),
        max_pages=4,
        page_size=12,
        max_relationships=12,
    )
    assert result["usernames"] == ["beta", "gamma"]
    assert result["complete"] is True
    assert result["rows"] == [
        {
            "owner_username": "alpha",
            "username": "beta",
            "user_id": "9007199254740993",
            "observed_at": result["rows"][0]["observed_at"],
        },
        {"owner_username": "alpha", "username": "gamma", "user_id": None, "observed_at": result["observed_at"]},
    ]
    assert client.get_json.call_args.kwargs["params"]["max_id"] == "next"
    assert client.get_json.call_args.kwargs["cookies"] == {}


def test_anonymous_gate_stops_list_requests_and_retains_later_public_counts(monkeypatch):
    session = Mock()
    session.__enter__ = Mock(return_value=session)
    session.__exit__ = Mock(return_value=None)
    session.headers = {}
    monkeypatch.setattr(public.requests, "Session", lambda: session)
    client = Mock()
    client.get_text.side_effect = [
        _profile("alpha", "6 Followers, 1 Following"),
        _profile("beta", "8 Followers, 9 Following", profile_id="456"),
    ]
    client.get_json.side_effect = InstagramRequestFailure("unauthorized", status_code=401, retryable=False)
    monkeypatch.setattr(public, "PublicRequestClient", lambda **_: client)

    captures = public.collect_public_lists(
        ["alpha", "beta"], ("following", "followers"), max_pages=5, page_size=12, max_relationships=25
    )

    assert session.trust_env is False
    assert client.get_json.call_count == 2
    assert captures["alpha"]["following"]["error"] == "authentication_required"
    assert captures["alpha"]["following"]["http_status"] == 401
    assert "usernames" not in captures["alpha"]["following"]
    assert captures["beta"]["following"]["reported_count"] == 9
    assert captures["beta"]["following"]["skipped_after"] == "authentication_required"
    assert worker.compare_accounts(["alpha", "beta"], captures)[0]["classification"] == "unverified"


def test_public_cli_does_not_load_authenticated_environment(monkeypatch, tmp_path):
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


def test_native_cli_reads_batch_input_with_saved_session(monkeypatch, tmp_path):
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"usernames": ["Alpha", "beta", "alpha"], "resultsLimit": 30}))
    destination = tmp_path / "capture.json"
    monkeypatch.setattr(
        sys,
        "argv",
        ["relationships_worker", "--provider", "native", "--input", str(batch), "--output", str(destination)],
    )
    load_env = Mock()
    monkeypatch.setattr(worker, "load_env", load_env)
    calls = []

    def collect(accounts, directions, config, profile_reader=None):
        assert callable(profile_reader)
        calls.append((accounts, directions, config))
        return {"accounts": {"alpha": {"following": {"complete": False, "usernames": ["beta"]}}}, "pairs": []}

    monkeypatch.setattr(worker, "collect_relationships", collect)
    assert worker.main() == 0
    assert calls == [
        (
            ["alpha", "beta"],
            ("following",),
            {"max_pages": 25, "page_size": 200, "max_relationships": 30, "delay_seconds": 1},
        )
    ]
    assert json.loads(destination.read_text())["provider"] == "native"
    load_env.assert_called_once()


def test_native_cli_rejects_public_checkpoint(monkeypatch, tmp_path):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "relationships_worker",
            "alpha",
            "--provider",
            "native",
            "--checkpoint",
            str(tmp_path / "c"),
            "--output",
            str(tmp_path / "o.json"),
        ],
    )
    with pytest.raises(SystemExit):
        worker.main()


def test_batch_limit_retains_unread_rows_and_followee_for_each_owner(monkeypatch, tmp_path):
    client = Mock()
    client.get_text.side_effect = [
        _profile("alpha", "1 Followers, 2 Following"),
        _profile("beta", "1 Followers, 1 Following", profile_id="456"),
    ]
    client.get_json.side_effect = [
        {"users": [{"username": "shared", "id": "70"}, {"username": "another"}]},
        {"users": [{"username": "shared", "id": "70"}]},
    ]
    monkeypatch.setattr(public, "PublicRequestClient", lambda **_: client)
    batch = tmp_path / "batch.json"
    batch.write_text(json.dumps({"usernames": ["@Alpha", "beta", "alpha"], "resultsLimit": 1}))
    checkpoint = tmp_path / "checkpoint"

    def run(filename):
        output = tmp_path / filename
        command = ["worker", "--input", str(batch), "--checkpoint", str(checkpoint), "--output", str(output)]
        monkeypatch.setattr(sys, "argv", command)
        status = worker.main()
        return status, json.loads(output.read_text())["accounts"]

    status, first = run("first.json")
    assert status == 1
    assert list(first["alpha"]) == ["following"]
    assert first["alpha"]["following"]["error"] == "result_limit"
    assert first["alpha"]["following"]["can_resume"] is True
    assert first["alpha"]["following"]["usernames"] == ["shared"]
    assert first["beta"]["following"]["rows"][0]["owner_username"] == "beta"

    status, second = run("second.json")
    assert status == 0
    assert client.get_text.call_count == client.get_json.call_count == 2
    assert second["alpha"]["following"]["usernames"] == ["another", "shared"]
    assert second["alpha"]["following"]["rows"][0]["owner_username"] == "alpha"
    assert second["alpha"]["following"]["can_resume"] is False
    assert second["beta"] == first["beta"]


def test_interrupted_page_resumes_from_last_committed_cursor(monkeypatch, tmp_path):
    client = Mock()
    client.get_text.return_value = _profile("alpha", "1 Followers, 2 Following")
    client.get_json.side_effect = [
        {"users": [{"username": "beta"}], "next_max_id": "next"},
        KeyboardInterrupt(),
        {"users": [{"username": "Beta"}, {"username": "other"}]},
    ]
    monkeypatch.setattr(public, "PublicRequestClient", lambda **_: client)
    output = tmp_path / "capture.json"
    monkeypatch.setattr(sys, "argv", ["worker", "alpha", "--direction", "following", "--output", str(output)])

    assert worker.main() == 130
    assert not output.exists()
    assert worker.main() == 0
    capture = json.loads(output.read_text())["accounts"]["alpha"]["following"]
    assert capture["usernames"] == ["beta", "other"]
    assert capture["pages_fetched"] == 2
    assert [call.kwargs["params"].get("max_id") for call in client.get_json.call_args_list] == [None, "next", "next"]


@pytest.mark.parametrize(
    ("pages", "count", "expected_error"),
    [
        ([{"users": []}], 0, None),
        ([{}], 0, "relationship_payload_unavailable"),
        ([{"users": [{"username": "beta"}]}], 5, "count_mismatch"),
        ([{"users": [{"username": "beta"}]}], None, "exact_count_unavailable"),
        ([{"users": [{"username": "beta", "followed_by": "wrong"}]}], 0, "invalid_relationship_rows"),
        ([{"users": [{"username": "beta"}], "has_more": True}], 1, "missing_continuation_cursor"),
        (
            [{"users": [{"username": "beta"}], "next_max_id": "again"}, {"users": [], "next_max_id": "again"}],
            1,
            "pagination_did_not_advance",
        ),
    ],
)
def test_completeness_checks_real_page_count_owner_and_continuation(pages, count, expected_error):
    client = Mock()
    client.get_json.side_effect = pages
    capture = public._list_capture(
        client,
        "alpha",
        "following",
        RelationshipProgress("123", reported_count=count),
        max_pages=2,
        page_size=20,
        max_relationships=20,
    )
    assert capture["complete"] is (expected_error is None)
    assert capture.get("error") == expected_error
    if expected_error == "count_mismatch":
        assert capture["usernames"] == ["beta"]
        pair = worker.compare_accounts(["alpha", "gamma"], {"alpha": {"following": capture}, "gamma": {}})[0]
        assert pair["first_follows_second"] is None


def test_checkpoint_locks_and_validates_scope(tmp_path):
    path = tmp_path / "checkpoint"
    scope = {"accounts": ["alpha"], "directions": ("following",), "page_size": 20}
    with open_checkpoint(path, **scope):
        with pytest.raises(ValueError, match="already in use"), open_checkpoint(path, **scope):
            pytest.fail("A second worker took the checkpoint lock.")
    with pytest.raises(ValueError, match="does not match"), open_checkpoint(path, **(scope | {"page_size": 21})):
        pytest.fail("A worker loaded a checkpoint from a different scope.")


def test_default_batches_can_complete_a_list_above_5000_rows(monkeypatch, tmp_path):
    reported_count = 7913
    client = Mock()
    client.get_text.return_value = _profile("alpha", "100 Followers, 7,913 Following")

    def get_page(_url, *, params, **_kwargs):
        start = int(params.get("max_id", 0))
        end = min(start + params["count"], reported_count)
        page = {"users": [{"username": f"followee_{index}", "id": index + 1} for index in range(start, end)]}
        if end < reported_count:
            page["next_max_id"] = str(end)
        return page

    client.get_json.side_effect = get_page
    monkeypatch.setattr(public, "PublicRequestClient", lambda **_: client)
    accounts, directions = ["alpha"], ("following",)
    limits = {"max_pages": 25, "page_size": 200, "max_relationships": 5000}

    def capture():
        with open_checkpoint(
            tmp_path / "checkpoint", accounts=accounts, directions=directions, page_size=limits["page_size"]
        ) as checkpoint:
            return public.collect_public_lists(accounts, directions, checkpoint=checkpoint, **limits)["alpha"][
                "following"
            ]

    first = capture()
    assert first["rows_collected"] == 5000
    assert first["error"] == "result_limit"
    assert first["can_resume"] is True
    second = capture()
    assert second["complete"] is True
    assert second["rows_collected"] == reported_count
    assert second["pages_fetched"] == 40
    assert client.get_json.call_args_list[25].kwargs["params"]["max_id"] == "5000"


@pytest.mark.parametrize(
    ("profile_id", "error"), [("456", "profile_identity_changed"), ("123", "profile_count_changed")]
)
def test_resume_checks_profile_identity_and_count(monkeypatch, tmp_path, profile_id, error):
    client = Mock()
    client.get_text.side_effect = [
        _profile("alpha", "100 Followers, 1 Following"),
        _profile("alpha", "100 Followers, 2 Following", profile_id=profile_id),
    ]
    client.get_json.side_effect = [
        {"users": [{"username": "beta"}], "next_max_id": "next"},
        {"users": [{"username": "gamma"}]},
    ]
    monkeypatch.setattr(public, "PublicRequestClient", lambda **_: client)
    accounts, directions = ["alpha"], ("following",)
    for _ in range(2):
        with open_checkpoint(tmp_path / "checkpoint", accounts=accounts, directions=directions, page_size=20) as state:
            result = public.collect_public_lists(
                accounts, directions, max_pages=1, page_size=20, max_relationships=20, checkpoint=state
            )["alpha"]["following"]
    assert result["error"] == error
    assert result["complete"] is False
    if profile_id == "456":
        assert "usernames" not in result
        assert client.get_json.call_count == 1
    else:
        assert result["usernames"] == ["beta", "gamma"]


def test_public_rate_limit_returns_server_delay_and_stops_requests(monkeypatch):
    def response(status, content_type, body):
        result = requests.Response()
        result.status_code = status
        result.headers["Content-Type"] = content_type
        result._content = body.encode()
        return result

    profile = response(200, "text/html", _profile("alpha", "1 Followers, 5 Following"))
    throttled = response(429, "application/json", "{}")
    throttled.headers["Retry-After"] = "90"
    session = Mock()
    session.__enter__ = Mock(return_value=session)
    session.__exit__ = Mock(return_value=None)
    session.headers = {}
    session.get.side_effect = [profile, throttled]
    monkeypatch.setattr(public.requests, "Session", lambda: session)

    capture = public.collect_public_lists(
        ["alpha", "beta"], ("following",), max_pages=2, page_size=20, max_relationships=50
    )
    result = capture["alpha"]["following"]
    assert result["error"] == "rate_limited"
    assert result["http_status"] == 429
    assert result["retry_after_seconds"] == 90
    assert not result["complete"]
    assert "usernames" not in result
    assert capture["beta"]["following"]["skipped_after"] == "rate_limited"
    assert session.get.call_count == 2
    assert all(call.kwargs["allow_redirects"] is False for call in session.get.call_args_list)
