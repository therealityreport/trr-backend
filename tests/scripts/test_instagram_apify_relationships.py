from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests

from scripts.socials.instagram import apify_relationships as apify
from scripts.socials.instagram import relationships_worker as worker


def reply(payload, status=200):
    return SimpleNamespace(status_code=status, json=lambda: payload)


def run(status="SUCCEEDED", **overrides):
    return reply(
        {
            "data": {
                "id": "run123",
                "actId": apify.ACTOR_ID,
                "status": status,
                "defaultDatasetId": "dataset123",
                "defaultKeyValueStoreId": "storage123",
                **overrides,
            }
        }
    )


def row(owner, related, direction="Followings"):
    return {"username_scrape": owner, "username": related, "type": direction}


def test_apify_batches_accounts_paginates_and_preserves_incomplete_lists(monkeypatch):
    monkeypatch.setattr(apify, "DATASET_PAGE_SIZE", 2)
    session = Mock()
    session.request.side_effect = [
        run("RUNNING"),
        run(),
        reply([row("Alpha", "beta"), row("alpha", "BETA")]),
        reply([row("beta", "alpha")]),
        reply({"continuations": [{"account": "beta", "dataToScrape": "Followings", "hasNextPage": True}]}),
    ]
    captures, receipt = apify.ApifyRelationshipScraper(session, "test-token").collect(
        ["alpha", "beta"],
        "following",
        max_relationships=100,
        expected_counts={"alpha": 1, "beta": 1},
        budget=Decimal("0.10"),
    )

    post, wait, first, second, _ = session.request.call_args_list
    assert post.args == ("POST", f"{apify.APIFY_API}/actors/{apify.ACTOR_ID}/runs")
    assert post.kwargs["params"]["maxTotalChargeUsd"] == "0.10"
    assert post.kwargs["allow_redirects"] is False
    assert post.kwargs["json"] == {"Account": ["alpha", "beta"], "dataToScrape": "Followings", "resultsLimit": 100}
    assert wait.kwargs["params"]["waitForFinish"] > 0
    assert [call.kwargs["params"]["offset"] for call in (first, second)] == [0, 2]
    assert receipt["status"] == "SUCCEEDED"
    assert captures["alpha"]["usernames"] == ["beta"]
    assert captures["alpha"]["complete"] is True
    assert captures["beta"]["usernames"] == ["alpha"]
    assert captures["beta"]["complete"] is False


def test_existing_run_is_read_only_and_partial_reads_retain_observed_followers(monkeypatch):
    monkeypatch.setattr(apify, "DATASET_PAGE_SIZE", 1)
    session = Mock()
    session.request.side_effect = [
        run(),
        reply({"Account": ["alpha"], "dataToScrape": "Followers", "resultsLimit": 25}),
        reply([row("alpha", "beta", "Followers")]),
        reply({}, status=429),
        reply(None, status=404),
    ]
    captures, receipt = apify.ApifyRelationshipScraper(session, "test-token").collect(
        ["alpha"], "followers", max_relationships=200, expected_counts={"alpha": 1}, run_id="run123"
    )
    assert all(call.args[0] == "GET" for call in session.request.call_args_list)
    assert captures["alpha"]["usernames"] == ["beta"]
    assert captures["alpha"]["complete"] is False
    assert receipt["error"] == "apify_http_429"


def test_saved_run_is_bound_to_actor_accounts_and_direction():
    session = Mock()
    session.request.side_effect = [
        run(),
        reply({"Account": ["other"], "dataToScrape": "Followers", "resultsLimit": 25}),
    ]
    scraper = apify.ApifyRelationshipScraper(session, "test-token")
    with pytest.raises(apify.ApifyRelationshipError, match="apify_saved_input_mismatch"):
        scraper.collect(["alpha"], "following", max_relationships=25, expected_counts={}, run_id="run123")
    assert session.request.call_count == 2


def test_uncertain_start_is_never_replayed_or_followed_by_another_paid_run():
    session = Mock()
    session.request.side_effect = [reply({"data": {"plan": {"tier": "FREE"}}}), requests.Timeout()]
    result = worker.collect_apify_relationships(
        apify.ApifyRelationshipScraper(session, "test-token"),
        ["alpha", "beta"],
        ("following", "followers"),
        max_relationships=25,
        charge_limit=Decimal("0.10"),
        run_id=None,
        expected_counts={},
    )
    assert [call.args[0] for call in session.request.call_args_list] == ["GET", "POST"]
    assert Decimal(session.request.call_args.kwargs["params"]["maxTotalChargeUsd"]) == Decimal("0.025")
    assert result["runs"][0]["error"] == "apify_start_outcome_unknown"
    assert result["accounts"]["beta"]["followers"]["skipped_after"] == "apify_start_outcome_unknown"
    assert result["pairs"][0]["classification"] == "unverified"


def test_free_plan_runs_each_account_under_one_combined_cap():
    session = Mock()
    session.request.side_effect = [
        reply({"data": {"plan": {"tier": "FREE"}}}),
        run(),
        reply([row("alpha", "beta")]),
        reply({"accounts": [{"account": "alpha", "status": "SUCCEEDED"}]}),
        run(id="run456"),
        reply([row("beta", "alpha")]),
        reply({"accounts": [{"account": "beta", "status": "SUCCEEDED"}]}),
    ]
    result = worker.collect_apify_relationships(
        apify.ApifyRelationshipScraper(session, "test-token"),
        ["alpha", "beta"],
        ("following",),
        max_relationships=25,
        charge_limit=Decimal("0.08"),
        run_id=None,
        expected_counts={},
    )
    starts = [call for call in session.request.call_args_list if call.args[0] == "POST"]
    assert [call.kwargs["json"]["Account"] for call in starts] == [["alpha"], ["beta"]]
    assert sum(Decimal(call.kwargs["params"]["maxTotalChargeUsd"]) for call in starts) == Decimal("0.08")
    assert [run["id"] for run in result["runs"]] == ["run123", "run456"]
    assert result["pairs"][0]["classification"] == "mutual"


def test_missing_actor_account_is_different_from_an_empty_following_list():
    session = Mock()
    session.request.side_effect = [
        run(),
        reply([row("alpha", "other")]),
        reply({"accounts": [{"account": "alpha", "status": "SUCCEEDED"}]}),
    ]
    captures, receipt = apify.ApifyRelationshipScraper(session, "test-token").collect(
        ["alpha", "beta"],
        "following",
        max_relationships=25,
        expected_counts={"beta": 0},
        budget=Decimal("0.10"),
    )
    assert receipt["unprocessed_accounts"] == ["beta"]
    assert captures["beta"]["complete"] is False
    assert captures["beta"]["error"] == "apify_account_not_processed"


def test_actor_quota_stops_batch_even_when_apify_marks_run_successful():
    session = Mock()
    session.request.side_effect = [
        reply({"data": {"plan": {"tier": "FREE"}}}),
        run(),
        reply([row("alpha", "beta")]),
        reply({"status": "SUCCEEDED", "accounts": [{"account": "alpha", "status": "SUCCEEDED"}]}),
        run(id="run456"),
        reply([]),
        reply({"status": "FREE_API_DAILY_LIMIT_REACHED", "success": False, "accounts": [], "resultsDelivered": 0}),
    ]
    result = worker.collect_apify_relationships(
        apify.ApifyRelationshipScraper(session, "test-token"),
        ["alpha", "beta", "gamma"],
        ("following",),
        max_relationships=25,
        charge_limit=Decimal("0.15"),
        run_id=None,
        expected_counts={},
    )
    starts = [call.kwargs["json"]["Account"] for call in session.request.call_args_list if call.args[0] == "POST"]
    assert starts == [["alpha"], ["beta"]]
    assert result["accounts"]["alpha"]["following"]["usernames"] == ["beta"]
    assert result["accounts"]["beta"]["following"]["error"] == "apify_free_daily_limit"
    assert result["accounts"]["gamma"]["following"]["skipped_after"] == "apify_free_daily_limit"
