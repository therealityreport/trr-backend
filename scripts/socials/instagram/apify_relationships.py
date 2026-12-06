"""HTTP adapter for the Apify Instagram relationship actor."""

from __future__ import annotations

import re
import sys
import time
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import requests

ACTOR_ID = "jWD4G57HhqYY0mFhd"
APIFY_API = "https://api.apify.com/v2"
ACTOR_DIRECTIONS = {"followers": "Followers", "following": "Followings"}
TERMINAL_STATUSES = {"SUCCEEDED", "FAILED", "ABORTED", "TIMED-OUT"}
DATASET_PAGE_SIZE = 1_000


class ApifyRelationshipError(RuntimeError):
    """An Apify error safe to include in a local capture report."""


def _handle(value: object) -> str:
    if isinstance(value, str):
        username = value.strip().lower()
        if re.fullmatch(r"[a-z0-9._]{1,30}", username):
            return username
    return ""


def _resource_id(value: object) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9]{1,64}", value):
        raise ApifyRelationshipError("apify_invalid_resource_id")
    return value


class ApifyRelationshipScraper:
    def __init__(self, session: requests.Session, token: str) -> None:
        self.session = session
        self.headers = {"Authorization": f"Bearer {token}"}

    def _json(self, method: str, path: str, *, optional: bool = False, timeout: int = 20, **kwargs: Any) -> Any:
        try:
            response = self.session.request(
                method,
                f"{APIFY_API}/{path}",
                headers=self.headers,
                timeout=(5, timeout),
                allow_redirects=False,
                **kwargs,
            )
        except requests.RequestException as exc:
            if method == "POST":
                raise ApifyRelationshipError("apify_start_outcome_unknown") from exc
            raise ApifyRelationshipError("apify_read_failed") from exc
        if optional and response.status_code == 404:
            return None
        if method == "POST" and (response.status_code >= 500 or response.status_code == 408):
            raise ApifyRelationshipError("apify_start_outcome_unknown")
        if not 200 <= response.status_code < 300:
            raise ApifyRelationshipError(f"apify_http_{response.status_code}")
        try:
            return response.json()
        except ValueError as exc:
            code = "apify_start_outcome_unknown" if method == "POST" else "apify_invalid_json"
            raise ApifyRelationshipError(code) from exc

    def _run_record(self, payload: Any) -> dict:
        data = payload.get("data") if isinstance(payload, dict) else None
        if not isinstance(data, dict) or data.get("actId") != ACTOR_ID:
            raise ApifyRelationshipError("apify_unexpected_actor_run")
        _resource_id(data.get("id"))
        return data

    def _get_run(self, run_id: str, wait: int = 0) -> dict:
        record = self._run_record(
            self._json("GET", f"actor-runs/{run_id}", params={"waitForFinish": wait}, timeout=wait + 15)
        )
        if record["id"] != run_id:
            raise ApifyRelationshipError("apify_run_id_mismatch")
        return record

    def account_batches(self, accounts: list[str]) -> list[list[str]]:
        if len(accounts) == 1:
            return [accounts]
        try:
            profile = self._json("GET", "users/me")
        except ApifyRelationshipError as exc:
            if str(exc) != "apify_http_403":
                raise
            return [[account] for account in accounts]
        user = profile.get("data", {}) if isinstance(profile, dict) else {}
        plan = user.get("plan") if isinstance(user, dict) else None
        tier = (plan.get("tier") or plan.get("id")) if isinstance(plan, dict) else plan
        return (
            [accounts]
            if isinstance(tier, str) and tier.upper() not in {"", "FREE"}
            else [[account] for account in accounts]
        )

    def collect(
        self,
        accounts: list[str],
        direction: str,
        *,
        max_relationships: int,
        expected_counts: dict[str, int],
        budget: Decimal | None = None,
        run_id: str | None = None,
        timeout_seconds: int = 900,
    ) -> tuple[dict[str, dict], dict]:
        actor_direction = ACTOR_DIRECTIONS[direction]
        if run_id is not None:
            run_id = _resource_id(run_id)
            run = self._get_run(run_id)
            storage = _resource_id(run.get("defaultKeyValueStoreId"))
            run_input = self._json("GET", f"key-value-stores/{storage}/records/INPUT")
            sources = run_input.get("Account") if isinstance(run_input, dict) else None
            if (
                not isinstance(sources, list)
                or {_handle(value) for value in sources} != set(accounts)
                or run_input.get("dataToScrape") != actor_direction
            ):
                raise ApifyRelationshipError("apify_saved_input_mismatch")
            if type(run_input.get("resultsLimit")) is int and run_input["resultsLimit"] > 0:
                max_relationships = run_input["resultsLimit"]
        else:
            if budget is None or not budget.is_finite() or budget <= 0:
                raise ApifyRelationshipError("apify_charge_limit_required")
            payload = self._json(
                "POST",
                f"actors/{ACTOR_ID}/runs",
                params={"maxTotalChargeUsd": str(budget), "timeout": timeout_seconds, "restartOnError": "false"},
                json={"Account": accounts, "dataToScrape": actor_direction, "resultsLimit": max_relationships},
            )
            try:
                run = self._run_record(payload)
            except ApifyRelationshipError as exc:
                raise ApifyRelationshipError("apify_start_outcome_unknown") from exc
            run_id = run["id"]
            print(f"Apify {direction} run: {run_id}", file=sys.stderr, flush=True)

        deadline = time.monotonic() + timeout_seconds
        read_error = None
        while run.get("status") not in TERMINAL_STATUSES:
            remaining = int(deadline - time.monotonic())
            if remaining <= 0:
                break
            try:
                run = self._get_run(run_id, min(remaining, 25))
            except ApifyRelationshipError as exc:
                read_error = str(exc)
                break

        results = {account: set() for account in accounts}
        stop_code = None
        dataset_id = None
        invalid_rows = 0
        try:
            dataset_id = _resource_id(run.get("defaultDatasetId"))
            limit = len(accounts) * max_relationships
            for offset in range(0, limit, DATASET_PAGE_SIZE):
                page_size = min(limit - offset, DATASET_PAGE_SIZE)
                page = self._json(
                    "GET",
                    f"datasets/{dataset_id}/items",
                    params={
                        "format": "json",
                        "offset": offset,
                        "limit": page_size,
                        "fields": "username_scrape,type,username",
                    },
                )
                if not isinstance(page, list) or len(page) > page_size:
                    raise ApifyRelationshipError("apify_invalid_dataset_page")
                for row in page:
                    if not isinstance(row, dict):
                        invalid_rows += 1
                        continue
                    owner = _handle(row.get("username_scrape"))
                    related = _handle(row.get("username"))
                    if owner not in results or not related or row.get("type") != actor_direction:
                        invalid_rows += 1
                        continue
                    results[owner].add(related)
                if len(page) < page_size:
                    break
        except ApifyRelationshipError as exc:
            stop_code = str(exc)

        more = {}
        reported_accounts = None
        actor_status = None
        if run.get("status") in TERMINAL_STATUSES:
            try:
                storage = _resource_id(run.get("defaultKeyValueStoreId"))
                output = self._json("GET", f"key-value-stores/{storage}/records/OUTPUT", optional=True)
                if isinstance(output, dict):
                    actor_status = output.get("status")
                    if actor_status == "FREE_API_DAILY_LIMIT_REACHED":
                        stop_code = "apify_free_daily_limit"
                    elif output.get("success") is False:
                        stop_code = stop_code or "apify_extraction_incomplete"
                continuations = output.get("continuations") if isinstance(output, dict) else None
                actor_accounts = output.get("accounts") if isinstance(output, dict) else None
                if isinstance(actor_accounts, list):
                    reported_accounts = {
                        _handle(entry.get("account")): entry.get("status")
                        for entry in actor_accounts
                        if isinstance(entry, dict)
                    }
                if isinstance(continuations, list):
                    for entry in continuations:
                        if isinstance(entry, dict) and entry.get("dataToScrape") == actor_direction:
                            account = _handle(entry.get("account"))
                            if account in results and isinstance(entry.get("hasNextPage"), bool):
                                more[account] = entry["hasNextPage"]
            except ApifyRelationshipError as exc:
                stop_code = stop_code or str(exc)

        observed_at = run.get("finishedAt") or datetime.now(UTC).isoformat()
        captures = {}
        for account, usernames in results.items():
            count = expected_counts.get(account)
            not_processed = reported_accounts is not None and account not in reported_accounts and not usernames
            captures[account] = {
                "observed_at": observed_at,
                "reported_count": count,
                "has_more": more.get(account),
                "complete": (
                    run.get("status") == "SUCCEEDED"
                    and stop_code is None
                    and invalid_rows == 0
                    and not not_processed
                    and more.get(account) is not True
                    and count == len(usernames)
                ),
                "usernames": sorted(usernames),
            }
            if not_processed:
                captures[account]["error"] = stop_code or "apify_account_not_processed"
            elif reported_accounts is not None and reported_accounts.get(account) != "SUCCEEDED":
                captures[account]["complete"] = False
        return captures, {
            "id": run_id,
            "status": run.get("status"),
            "actor_status": actor_status,
            "build": run.get("buildNumber"),
            "dataset_id": dataset_id,
            "results_limit_per_account": max_relationships,
            "invalid_rows": invalid_rows,
            "unprocessed_accounts": [a for a, capture in captures.items() if capture.get("error")],
            "error": read_error or stop_code,
        }
