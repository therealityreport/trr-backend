"""Export an on-demand Instagram relationship capture without database writes."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Iterable
from datetime import UTC, datetime
from itertools import combinations
from pathlib import Path

from requests import RequestException

from scripts.socials.instagram.public_relationships import collect_public_lists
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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("accounts", nargs="+", help="Instagram usernames")
    parser.add_argument("--provider", choices=("public", "native"), default="public")
    parser.add_argument("--direction", choices=("both", "followers", "following"), default="both")
    parser.add_argument("--max-pages", type=int, choices=range(1, 26), default=25, metavar="1–25")
    parser.add_argument("--page-size", type=int, choices=range(1, 201), default=200, metavar="1–200")
    parser.add_argument("--max-relationships", type=int, choices=range(1, 5001), default=5000, metavar="1–5000")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        accounts = list(dict.fromkeys(_local_normalize_social_account_profile_handle(arg) for arg in args.accounts))
    except ValueError as exc:
        parser.error(str(exc))
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error("--output must name a new file in an existing directory")
    directions = ("following", "followers") if args.direction == "both" else (args.direction,)
    limits = {
        "max_pages": args.max_pages,
        "page_size": args.page_size,
        "max_relationships": args.max_relationships,
    }
    if args.provider == "native":
        load_env()
        result = collect_relationships(accounts, directions, limits | {"delay_seconds": 1})
    else:
        started_at = datetime.now(UTC).isoformat()
        captures = collect_public_lists(accounts, directions, **limits)
        result = {
            "started_at": started_at,
            "provider": "public",
            "accounts": captures,
            "pairs": compare_accounts(accounts, captures),
        }
    descriptor = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
        output.write("\n")
    if args.provider == "public":
        return 0 if all(item["complete"] for account in result["accounts"].values() for item in account.values()) else 1
    return 0 if any("usernames" in item for account in result["accounts"].values() for item in account.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
