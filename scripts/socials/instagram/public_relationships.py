"""Collect Instagram relationship data exposed to an anonymous HTTP client."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from html.parser import HTMLParser
from urllib.parse import urlsplit

import requests

from scripts.socials.instagram.relationship_checkpoint import (
    RelationshipCheckpoint,
    RelationshipProgress,
    RelationshipRow,
)
from trr_backend.socials.instagram.constants import AUTH_FATAL_MESSAGES
from trr_backend.socials.instagram.public_response import PublicRequestClient
from trr_backend.socials.instagram.request_client import InstagramRequestFailure

ORIGIN = "https://www.instagram.com"
USERNAME = re.compile(r"[a-z0-9._]{1,30}")
PROFILE_ID = re.compile(r'"profilePage_([0-9]+)"\s*,\s*"profile_id"\s*:\s*"\1"')
COUNTS = re.compile(r"^([\d,]+(?:\.\d+)?[KMB]?) Followers,\s*([\d,]+(?:\.\d+)?[KMB]?) Following\b", re.I)
TIMEOUT = (5, 12)
ERROR_NAMES = {
    "unauthorized": "authentication_required",
    "login_required": "authentication_required",
    "redirect_login": "authentication_required",
    "require_login": "authentication_required",
    "forbidden": "access_forbidden",
}
LIST_STOPS = (AUTH_FATAL_MESSAGES - ERROR_NAMES.keys()) | set(ERROR_NAMES.values())


class _ProfileMetadata(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.canonical = ""
        self.description = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        values = dict(attrs)
        if tag == "link" and values.get("rel") == "canonical":
            self.canonical = values.get("href") or ""
        elif tag == "meta" and values.get("property") == "og:description":
            self.description = values.get("content") or ""


def _profile_metadata(html: str, account: str) -> tuple[str | None, dict[str, str]]:
    metadata = _ProfileMetadata()
    metadata.feed(html)
    try:
        destination = urlsplit(metadata.canonical)
        correct_owner = (
            destination.scheme == "https"
            and destination.hostname == "www.instagram.com"
            and destination.path.rstrip("/").lower() == f"/{account}"
        )
    except ValueError:
        correct_owner = False
    if not correct_owner:
        return None, {}
    identifiers = set(PROFILE_ID.findall(html))
    match = COUNTS.match(metadata.description)
    display_counts = dict(zip(("followers", "following"), match.groups(), strict=True)) if match else {}
    return identifiers.pop() if len(identifiers) == 1 else None, display_counts


def _reported_count(label: str | None) -> int | None:
    if label and re.fullmatch(r"\d+|\d{1,3}(?:,\d{3})+", label):
        return int(label.replace(",", ""))
    return None


def _normalize_row(raw: object, account: str, direction: str, observed_at: str) -> RelationshipRow | None:
    if not isinstance(raw, dict):
        return None
    handle = raw.get("username")
    if not isinstance(handle, str) or not USERNAME.fullmatch(username := handle.strip().lower()):
        return None
    for field in ("username_scrape", "followed_by"):
        if field in raw:
            owner = raw[field]
            if not isinstance(owner, str) or owner.strip().lower() != account:
                return None
    if "followed_by" in raw and direction != "following":
        return None
    if "type" in raw:
        row_direction = str(raw["type"]).strip().lower()
        if row_direction == "follower":
            row_direction = "followers"
        if row_direction != direction:
            return None
    user_id = None
    for field in ("id", "pk", "pk_id"):
        candidate = str(raw.get(field, ""))
        if re.fullmatch(r"[0-9]+", candidate):
            user_id = candidate
            break
    return {"owner_username": account, "username": username, "user_id": user_id, "observed_at": observed_at}


def _set_continuation(progress: RelationshipProgress, body: dict) -> None:
    cursor = body.get("next_max_id")
    progress.next_cursor = None
    if cursor is not None and type(cursor) not in (str, int):
        progress.pagination_error = "invalid_continuation_cursor"
        return
    cursor = str(cursor or "").strip()
    if not cursor:
        if body.get("has_more") or body.get("big_list"):
            progress.pagination_error = "missing_continuation_cursor"
    elif cursor in progress.seen_cursors:
        progress.pagination_error = "pagination_did_not_advance"
    else:
        progress.seen_cursors.append(cursor)
        progress.next_cursor = cursor


def _request_failure(exc: InstagramRequestFailure) -> dict:
    failure = {"error": ERROR_NAMES.get(exc.error_code, exc.error_code)}
    if exc.status_code is not None:
        failure["http_status"] = exc.status_code
    if exc.retry_after_seconds is not None:
        failure["retry_after_seconds"] = exc.retry_after_seconds
    return failure


def _capture_result(progress: RelationshipProgress, *, can_resume: bool, failure: dict | None = None) -> dict:
    result = {
        "profile_id": progress.profile_id,
        "observed_at": progress.observed_at or datetime.now(UTC).isoformat(),
        "reported_count": progress.reported_count,
        "displayed_count": progress.displayed_count,
        "complete": False,
        "has_more": None,
        "pages_fetched": progress.pages_fetched,
        "rows_collected": len(progress.rows),
        "can_resume": can_resume and bool(progress.pending_rows or progress.next_cursor),
    }
    if progress.pages_fetched:
        result.update(
            usernames=sorted(row["username"] for row in progress.rows),
            rows=progress.rows,
            has_more=bool(progress.pending_rows or progress.next_cursor or progress.pagination_error),
        )
    if failure:
        return result | failure
    if not progress.pages_fetched:
        result["error"] = "list_page_unavailable"
    elif progress.pagination_error:
        result["error"] = progress.pagination_error
    elif progress.rejected_rows:
        result["error"] = "invalid_relationship_rows"
    elif progress.count_changed:
        result["error"] = "profile_count_changed"
    elif progress.reported_count is None:
        result["error"] = "exact_count_unavailable"
    elif progress.reported_count != len(progress.rows):
        result["error"] = "count_mismatch"
    else:
        result["complete"] = True
    return result


def _list_capture(
    client: PublicRequestClient,
    account: str,
    direction: str,
    progress: RelationshipProgress,
    *,
    max_pages: int,
    page_size: int,
    max_relationships: int,
    checkpoint: RelationshipCheckpoint | None = None,
) -> dict:
    starting_rows = len(progress.rows)
    if progress.pending_rows:
        progress.rows.extend(progress.pending_rows[:max_relationships])
        progress.pending_rows = progress.pending_rows[max_relationships:]
        if checkpoint:
            checkpoint.save(account, direction, progress)

    known_rows = {row["username"]: row for row in progress.rows + progress.pending_rows}
    known_ids = {row["user_id"] for row in known_rows.values() if row["user_id"] is not None}
    url = f"{ORIGIN}/api/v1/friendships/{progress.profile_id}/{direction}/"
    failure = None
    for _ in range(max_pages):
        remaining = max_relationships - (len(progress.rows) - starting_rows)
        if remaining <= 0 or (progress.pages_fetched and progress.next_cursor is None):
            break
        params: dict[str, int | str] = {"count": page_size}
        if progress.next_cursor:
            params["max_id"] = progress.next_cursor
        try:
            body = client.get_json(
                url,
                query_type=f"public_profile_{direction}",
                cookies={},
                headers={"Accept": "application/json", "X-IG-App-ID": "936619743392459"},
                params=params,
                timeout=TIMEOUT,
            )
        except InstagramRequestFailure as exc:
            failure = _request_failure(exc)
            break
        except requests.RequestException:
            failure = {"error": "request_failed"}
            break
        raw_rows = body.get("users", body.get("items"))
        if body.get("status", "ok") != "ok" or not isinstance(raw_rows, list):
            failure = {"error": "relationship_payload_unavailable"}
            break
        observed_at = datetime.now(UTC).isoformat()
        page_rows = []
        for raw in raw_rows:
            row = _normalize_row(raw, account, direction, observed_at)
            if row is None:
                progress.rejected_rows += 1
                continue
            username, user_id = row["username"], row["user_id"]
            if username in known_rows:
                original = known_rows[username]
                if user_id and original["user_id"] is None and user_id not in known_ids:
                    original["user_id"] = user_id
                    known_ids.add(user_id)
                elif user_id and user_id != original["user_id"]:
                    progress.rejected_rows += 1
                continue
            if user_id and user_id in known_ids:
                progress.rejected_rows += 1
                continue
            known_rows[username] = row
            if user_id:
                known_ids.add(user_id)
            page_rows.append(row)
        progress.rows.extend(page_rows[:remaining])
        progress.pending_rows = page_rows[remaining:]
        progress.pages_fetched += 1
        progress.observed_at = observed_at
        _set_continuation(progress, body)
        if checkpoint:
            checkpoint.save(account, direction, progress)

    if not failure and (progress.pending_rows or progress.next_cursor):
        reached_row_limit = len(progress.rows) - starting_rows == max_relationships
        failure = {"error": "result_limit" if reached_row_limit else "page_limit"}
    return _capture_result(progress, can_resume=checkpoint is not None, failure=failure)


def _read_profile(client: PublicRequestClient, account: str) -> tuple[str | None, dict[str, str], dict]:
    if not USERNAME.fullmatch(account):
        return None, {}, {"error": "invalid_public_profile"}
    try:
        html = client.get_text(
            f"{ORIGIN}/{account}/",
            query_type="public_profile",
            headers={"Accept": "text/html"},
            cookies={},
            timeout=TIMEOUT,
        )
    except InstagramRequestFailure as exc:
        return None, {}, _request_failure(exc)
    except requests.RequestException:
        return None, {}, {"error": "profile_request_failed"}
    profile_id, counts = _profile_metadata(html, account)
    failure = {} if profile_id else {"error": "profile_id_unavailable"}
    return profile_id, counts, failure


def collect_public_lists(
    accounts: list[str],
    directions: tuple[str, ...],
    *,
    max_pages: int,
    page_size: int,
    max_relationships: int,
    checkpoint: RelationshipCheckpoint | None = None,
) -> dict[str, dict]:
    captures: dict[str, dict] = {account: {} for account in accounts}
    blocked_directions: dict[str, str] = {}
    rate_limited = False
    with requests.Session() as session:
        # A fresh session cannot inherit .netrc credentials, proxies or saved browser state.
        session.trust_env = False
        session.headers["Accept-Language"] = "en-US,en;q=0.9"
        client = PublicRequestClient(session=session)
        for account in accounts:
            saved = {direction: checkpoint.load(account, direction) if checkpoint else None for direction in directions}
            profile_id, counts, profile_failure = None, {}, {}
            if not rate_limited and any(state is None or state.next_cursor for state in saved.values()):
                profile_id, counts, profile_failure = _read_profile(client, account)
            for direction, state in saved.items():
                if state and state.next_cursor is None:
                    failure = None
                elif profile_failure:
                    failure = profile_failure
                elif rate_limited:
                    failure = {"skipped_after": "rate_limited"}
                elif direction in blocked_directions:
                    failure = {"skipped_after": blocked_directions[direction]}
                else:
                    failure = None

                if state and state.next_cursor and profile_id and profile_id != state.profile_id:
                    state = None
                    failure = {"error": "profile_identity_changed"}
                if state is None:
                    state = RelationshipProgress(profile_id=profile_id)
                if not state.pages_fetched or (state.next_cursor and profile_id):
                    label = counts.get(direction)
                    count = _reported_count(label)
                    if state.first_exact_count is None:
                        state.first_exact_count = count
                    count_changed = count is not None and state.first_exact_count != count
                    state.count_changed = state.count_changed or count_changed
                    state.reported_count, state.displayed_count = count, label
                    if count_changed and checkpoint:
                        checkpoint.save(account, direction, state)

                if failure:
                    capture = _capture_result(state, can_resume=checkpoint is not None, failure=failure)
                else:
                    capture = _list_capture(
                        client,
                        account,
                        direction,
                        state,
                        max_pages=max_pages,
                        page_size=page_size,
                        max_relationships=max_relationships,
                        checkpoint=checkpoint,
                    )
                error = capture.get("error")
                if not failure and error in LIST_STOPS:
                    blocked_directions[direction] = error
                rate_limited = rate_limited or error == "rate_limited"
                captures[account][direction] = capture
    return captures
