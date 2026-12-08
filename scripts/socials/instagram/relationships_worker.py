"""Export an on-demand Instagram relationship capture without database writes."""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from itertools import combinations
from pathlib import Path
from tempfile import NamedTemporaryFile

import requests
from requests import RequestException

from scripts.socials.instagram.public_relationships import (
    USERNAME,
    _read_profile,
    _reported_count,
    collect_public_lists,
)
from scripts.socials.instagram.relationship_checkpoint import open_checkpoint
from trr_backend.socials.instagram.profile_stages import (
    _fetch_instagram_relationship_rows,
    _local_normalize_social_account_profile_handle,
)
from trr_backend.socials.instagram.public_response import PublicRequestClient
from trr_backend.socials.instagram.request_client import InstagramRequestFailure
from trr_backend.utils.env import load_env

MAX_RELATIONSHIPS = 5000
PROFILE_FAILURE_STOP = 2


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


def public_profile_reader() -> Callable[[str], dict | None]:
    """Read profile IDs and exact counts from the signed-out profile page, once per account."""
    session = requests.Session()
    session.trust_env = False
    session.headers["Accept-Language"] = "en-US,en;q=0.9"
    client = PublicRequestClient(session=session)
    cache: dict[str, dict | None] = {}

    def read(account: str) -> dict | None:
        if account not in cache:
            profile_id, counts, _failure = _read_profile(client, account)
            user = {"id": profile_id} if profile_id else None
            if user is not None:
                for direction, key in (("followers", "follower_count"), ("following", "following_count")):
                    exact = _reported_count(counts.get(direction))
                    if exact is not None:
                        user[key] = exact
            cache[account] = {"data": {"user": user}} if user else None
        return cache[account]

    return read


def collect_relationships(
    accounts: list[str],
    directions: Iterable[str],
    config: dict,
    profile_reader: Callable[[str], dict | None] | None = None,
) -> dict:
    started_at = datetime.now(UTC).isoformat()
    captures: dict[str, dict] = {account: {} for account in accounts}
    unresolved_profiles = set()
    stop_code = None
    # A signed-out saved session makes every profile lookup fail. Stop before it is resent for each account.
    any_success = False
    consecutive_profile_failures = 0
    for direction in directions:
        for account in accounts:
            if stop_code:
                captures[account][direction] = {"complete": False, "skipped_after": stop_code}
                continue
            if account in unresolved_profiles:
                captures[account][direction] = {"complete": False, "skipped_after": "missing_profile_id"}
                continue
            account_config = dict(config)
            if profile_reader is not None:
                known_profile = profile_reader(account)
                if known_profile:
                    account_config["known_profile_payload"] = known_profile
            try:
                rows, meta = _fetch_instagram_relationship_rows(
                    account_handle=account, direction=direction, config=account_config
                )
            except (RequestException, RuntimeError) as exc:
                code = getattr(exc, "error_code", "instagram_relationship_request_failed")
                captures[account][direction] = {"complete": False, "error": code}
                if code == f"instagram_{direction}_missing_profile_id":
                    unresolved_profiles.add(account)
                    consecutive_profile_failures += 1
                    if not any_success and consecutive_profile_failures >= PROFILE_FAILURE_STOP:
                        stop_code = "profile_lookup_failing_check_saved_session"
                else:
                    consecutive_profile_failures = 0
                if isinstance(exc, InstagramRequestFailure) and (not exc.retryable or exc.status_code == 429):
                    stop_code = code
                continue
            any_success = True
            consecutive_profile_failures = 0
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


def _read_batch(path: Path) -> tuple[list[str], int | None]:
    batch = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(batch, dict) or set(batch) - {"usernames", "resultsLimit"}:
        raise ValueError("Batch input must be an object with usernames and an optional resultsLimit.")
    accounts = batch.get("usernames")
    if not isinstance(accounts, list) or not accounts or not all(isinstance(account, str) for account in accounts):
        raise ValueError("Batch usernames must be a nonempty list of Instagram usernames.")
    limit = batch.get("resultsLimit")
    if "resultsLimit" in batch and (type(limit) is not int or not 1 <= limit <= MAX_RELATIONSHIPS):
        raise ValueError(f"resultsLimit must be an integer between 1 and {MAX_RELATIONSHIPS}.")
    return accounts, limit


def _write_capture(path: Path, result: dict) -> None:
    with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=".relationship-capture-") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
        output.write("\n")
        output.flush()
        os.fsync(output.fileno())
        os.link(output.name, path)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("accounts", nargs="*", help="Instagram usernames")
    parser.add_argument("--input", type=Path, help="JSON file with usernames and optional resultsLimit")
    parser.add_argument("--provider", choices=("public", "native"), default="public")
    parser.add_argument("--direction", choices=("both", "followers", "following"))
    parser.add_argument("--max-pages", type=int, choices=range(1, 26), default=25, metavar="1–25")
    parser.add_argument("--page-size", type=int, choices=range(1, 201), default=200, metavar="1–200")
    parser.add_argument("--max-relationships", type=int, choices=range(1, MAX_RELATIONSHIPS + 1), metavar="1–5000")
    parser.add_argument("--checkpoint", type=Path, help="Public-mode checkpoint directory to create or resume")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    if bool(args.accounts) == bool(args.input):
        parser.error("Enter account usernames or supply --input.")
    if args.provider == "native" and args.checkpoint:
        parser.error("--checkpoint requires the public provider.")
    if args.output.exists() or not args.output.parent.is_dir():
        parser.error("--output must name a new file in an existing directory")
    try:
        input_accounts, batch_limit = _read_batch(args.input) if args.input else (args.accounts, None)
        accounts = list(dict.fromkeys(_local_normalize_social_account_profile_handle(arg) for arg in input_accounts))
        if args.input and any(not USERNAME.fullmatch(account) for account in accounts):
            raise ValueError("Batch input contains an invalid Instagram username.")
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.max_relationships and batch_limit is not None:
        parser.error("Set the row limit with resultsLimit or --max-relationships.")
    direction = args.direction or ("following" if args.input else "both")
    directions = ("following", "followers") if direction == "both" else (direction,)
    limits = {
        "max_pages": args.max_pages,
        "page_size": args.page_size,
        "max_relationships": args.max_relationships or batch_limit or MAX_RELATIONSHIPS,
    }
    try:
        if args.provider == "native":
            load_env()
            result = {"provider": "native"} | collect_relationships(
                accounts, directions, limits | {"delay_seconds": 1}, profile_reader=public_profile_reader()
            )
        else:
            checkpoint_path = args.checkpoint or args.output.with_name(f"{args.output.name}.checkpoint")
            output_path = args.output.resolve()
            if output_path.is_relative_to(checkpoint_path.resolve()):
                raise ValueError("Output must be outside the checkpoint directory.")
            started_at = datetime.now(UTC).isoformat()
            with open_checkpoint(
                checkpoint_path, accounts=accounts, directions=directions, page_size=args.page_size
            ) as checkpoint:
                captures = collect_public_lists(accounts, directions, checkpoint=checkpoint, **limits)
            result = {
                "started_at": started_at,
                "provider": "public",
                "accounts": captures,
                "pairs": compare_accounts(accounts, captures),
            }
        _write_capture(args.output, result)
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    except KeyboardInterrupt:
        if args.provider == "public":
            print("Capture interrupted. Saved pages are available in the checkpoint.", file=sys.stderr)
        return 130
    if args.provider == "public":
        return 0 if all(item["complete"] for account in result["accounts"].values() for item in account.values()) else 1
    return 0 if any("usernames" in item for account in result["accounts"].values() for item in account.values()) else 1


if __name__ == "__main__":
    raise SystemExit(main())
