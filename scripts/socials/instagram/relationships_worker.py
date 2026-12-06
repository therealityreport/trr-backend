"""Export an on-demand Instagram relationship capture without database writes."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import ROUND_DOWN, Decimal, InvalidOperation, localcontext
from itertools import combinations, product
from pathlib import Path

from requests import RequestException, Session

from scripts.socials.instagram.apify_relationships import ApifyRelationshipError, ApifyRelationshipScraper
from trr_backend.socials.instagram.profile_stages import (
    _fetch_instagram_relationship_rows,
    _local_normalize_social_account_profile_handle,
)
from trr_backend.socials.instagram.request_client import InstagramRequestFailure
from trr_backend.utils.env import load_env


def compare_accounts(accounts: list[str], captures: dict) -> list[dict]:
    observed = {
        (account, direction): set(record.get("usernames", ()))
        for account, directions in captures.items()
        for direction, record in directions.items()
    }

    def follows(source: str, target: str) -> bool | None:
        outgoing = captures[source].get("following", {})
        incoming = captures[target].get("followers", {})
        if target in observed.get((source, "following"), ()) or source in observed.get((target, "followers"), ()):
            return True
        if outgoing.get("complete") or incoming.get("complete"):
            return False
        return None

    results = []
    for first, second in combinations(accounts, 2):
        forward, reverse = follows(first, second), follows(second, first)
        if forward is None or reverse is None:
            classification = "unverified"
        elif forward and reverse:
            classification = "mutual"
        elif forward or reverse:
            classification = "one_way"
        else:
            classification = "neither"
        results.append(
            {
                "first": first,
                "second": second,
                "first_follows_second": forward,
                "second_follows_first": reverse,
                "classification": classification,
            }
        )
    return results


def collect_relationships(accounts: list[str], directions: Iterable[str], config: dict) -> dict:
    started_at = datetime.now(UTC).isoformat()
    captures: dict[str, dict] = {account: {} for account in accounts}
    unresolved_profiles = set()
    stop_code = None
    for direction in directions:
        for account in accounts:
            if stop_code:
                captures[account][direction] = {"complete": False, "skipped_after": stop_code}
                continue
            if account in unresolved_profiles:
                captures[account][direction] = {"complete": False, "skipped_after": "missing_profile_id"}
                continue
            try:
                rows, meta = _fetch_instagram_relationship_rows(
                    account_handle=account, direction=direction, config=config
                )
            except (RequestException, RuntimeError) as exc:
                code = getattr(exc, "error_code", "instagram_relationship_request_failed")
                captures[account][direction] = {"complete": False, "error": code}
                if code == f"instagram_{direction}_missing_profile_id":
                    unresolved_profiles.add(account)
                if isinstance(exc, InstagramRequestFailure) and (not exc.retryable or exc.status_code == 429):
                    stop_code = code
                continue
            captures[account][direction] = {
                "observed_at": datetime.now(UTC).isoformat(),
                "profile_id": meta["profile_id"],
                "reported_count": meta[f"profile_{direction}_count"],
                "pages_fetched": meta["pages_fetched"],
                "has_more": meta["has_more"],
                "complete": meta["source_is_complete"],
                "usernames": sorted({row["username"].strip().lower() for row in rows}),
            }
    return {
        "started_at": started_at,
        "accounts": captures,
        "pairs": compare_accounts(accounts, captures),
    }


def collect_apify_relationships(
    scraper: ApifyRelationshipScraper,
    accounts: list[str],
    directions: tuple[str, ...],
    *,
    max_relationships: int,
    charge_limit: Decimal | None,
    run_id: str | None,
    expected_counts: dict[str, dict[str, int]],
) -> dict:
    started_at = datetime.now(UTC).isoformat()
    captures: dict[str, dict] = {account: {} for account in accounts}
    runs = []
    batches = [accounts] if run_id else scraper.account_batches(accounts)
    run_count = len(directions) * len(batches)
    with localcontext() as context:
        context.rounding = ROUND_DOWN
        budget = charge_limit / run_count if charge_limit is not None else None
    stop_code = None
    for direction, batch in product(directions, batches):
        if stop_code:
            for account in batch:
                captures[account][direction] = {"complete": False, "skipped_after": stop_code}
            continue
        scope = {"direction": direction, "requested_accounts": batch}
        try:
            rows, receipt = scraper.collect(
                batch,
                direction,
                max_relationships=max_relationships,
                expected_counts={
                    account: expected_counts[account][direction]
                    for account in batch
                    if direction in expected_counts.get(account, {})
                },
                budget=budget,
                run_id=run_id,
            )
        except ApifyRelationshipError as exc:
            error = str(exc)
            runs.append(scope | {"id": run_id, "error": error})
            for account in batch:
                captures[account][direction] = {"complete": False, "error": error}
            if error in {"apify_start_outcome_unknown", "apify_http_401", "apify_http_403", "apify_http_429"}:
                stop_code = error
            continue
        runs.append(scope | receipt)
        for account, capture in rows.items():
            captures[account][direction] = capture
        if receipt.get("error") in {"apify_free_daily_limit", "apify_http_429"}:
            stop_code = receipt["error"]
    return {
        "started_at": started_at,
        "provider": "apify",
        "runs": runs,
        "planned_runs": run_count,
        "accounts": captures,
        "pairs": compare_accounts(accounts, captures),
    }


def _apify_expected_counts(path: Path | None, accounts: list[str]) -> dict[str, dict[str, int]]:
    if path is None:
        return {}
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or any(
        handle not in accounts
        or not isinstance(values, dict)
        or any(
            direction not in {"followers", "following"} or type(count) is not int or count < 0
            for direction, count in values.items()
        )
        for handle, values in data.items()
    ):
        raise ValueError("--expected-counts must map requested usernames to nonnegative integer counts by direction")
    return data


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("accounts", nargs="+", help="Instagram usernames")
    parser.add_argument("--provider", choices=("native", "apify"), default="native")
    parser.add_argument("--direction", choices=("both", "followers", "following"), default="both")
    parser.add_argument("--max-pages", type=int, choices=range(1, 26), default=25, metavar="1–25")
    parser.add_argument("--page-size", type=int, choices=range(1, 201), default=200, metavar="1–200")
    parser.add_argument("--max-relationships", type=int, metavar="COUNT", help="Maximum rows per account")
    parser.add_argument("--max-charge-usd", metavar="USD", help="Total cap across all new Apify runs")
    parser.add_argument("--apify-run-id", help="Read one existing Apify run instead of starting a new run")
    parser.add_argument("--expected-counts", type=Path, help="JSON of independently observed profile counts for Apify")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        accounts = list(dict.fromkeys(_local_normalize_social_account_profile_handle(arg) for arg in args.accounts))
    except ValueError as exc:
        parser.error(str(exc))
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error("--output must name a new file in an existing directory")
    directions = ("following", "followers") if args.direction == "both" else (args.direction,)
    uses_apify = args.provider == "apify"
    limit = args.max_relationships if args.max_relationships is not None else (200 if uses_apify else 5000)
    minimum, maximum = (25, 500_000) if uses_apify else (1, 5000)
    if not minimum <= limit <= maximum:
        parser.error(f"--max-relationships must be between {minimum:,} and {maximum:,} for this provider")
    if not uses_apify and any(
        value is not None for value in (args.max_charge_usd, args.apify_run_id, args.expected_counts)
    ):
        parser.error("Apify options require --provider apify")

    load_env()
    if uses_apify:
        if args.apify_run_id and (len(directions) != 1 or args.max_charge_usd is not None):
            parser.error("--apify-run-id requires a single --direction and cannot start a new paid run")
        charge_limit = None
        if args.apify_run_id is None:
            try:
                charge_limit = Decimal(args.max_charge_usd or "")
                if not charge_limit.is_finite() or charge_limit <= 0:
                    raise ValueError
            except (InvalidOperation, ValueError):
                parser.error("starting an Apify run requires a positive --max-charge-usd")
        try:
            expected_counts = _apify_expected_counts(args.expected_counts, accounts)
        except (OSError, ValueError):
            parser.error("--expected-counts must be readable JSON mapping requested usernames to counts by direction")
        token = next(
            (
                value
                for key in ("TRR_APIFY_API_TOKEN", "APIFY_API_TOKEN", "APIFY_TOKEN")
                if (value := (os.getenv(key) or "").strip())
            ),
            "",
        )
        if not token:
            parser.error("set TRR_APIFY_API_TOKEN, APIFY_API_TOKEN, or APIFY_TOKEN")
        try:
            with Session() as session:
                result = collect_apify_relationships(
                    ApifyRelationshipScraper(session, token),
                    accounts,
                    directions,
                    max_relationships=limit,
                    charge_limit=charge_limit,
                    run_id=args.apify_run_id,
                    expected_counts=expected_counts,
                )
        except ApifyRelationshipError as exc:
            parser.exit(1, f"Apify preflight failed: {exc}\n")
    else:
        result = collect_relationships(
            accounts,
            directions,
            {
                "max_pages": args.max_pages,
                "page_size": args.page_size,
                "max_relationships": limit,
                "delay_seconds": 1,
            },
        )
    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
        output.write("\n")
    if uses_apify:
        return (
            0
            if len(result["runs"]) == result["planned_runs"]
            and all(
                run.get("status") == "SUCCEEDED"
                and not run.get("error")
                and not run.get("invalid_rows")
                and not run.get("unprocessed_accounts")
                for run in result["runs"]
            )
            else 1
        )
    return 0 if any("usernames" in item for account in result["accounts"].values() for item in account.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
