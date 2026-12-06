"""Collect Instagram relationship data exposed to an anonymous HTTP client."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from html.parser import HTMLParser
from urllib.parse import urlsplit

import requests

from trr_backend.socials.instagram.request_client import InstagramRequestClient, InstagramRequestFailure

ORIGIN = "https://www.instagram.com"
USERNAME = re.compile(r"[a-z0-9._]{1,30}")
PROFILE_ID = re.compile(r'"profilePage_([0-9]+)"\s*,\s*"profile_id"\s*:\s*"\1"')
COUNTS = re.compile(r"^([\d,]+(?:\.\d+)?[KMB]?) Followers,\s*([\d,]+(?:\.\d+)?[KMB]?) Following\b", re.I)
LIST_STOPS = {"unauthorized", "login_required", "redirect_login", "require_login", "forbidden"}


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
    destination = urlsplit(metadata.canonical)
    if destination.hostname != "www.instagram.com" or destination.path.rstrip("/").lower() != f"/{account}":
        return None, {}
    identifiers = set(PROFILE_ID.findall(html))
    match = COUNTS.match(metadata.description)
    display_counts = dict(zip(("followers", "following"), match.groups(), strict=True)) if match else {}
    return identifiers.pop() if len(identifiers) == 1 else None, display_counts


def _reported_count(label: str | None) -> int | None:
    if label and re.fullmatch(r"\d+|\d{1,3}(?:,\d{3})+", label):
        return int(label.replace(",", ""))
    return None


def _list_capture(
    client: InstagramRequestClient,
    profile_id: str,
    direction: str,
    *,
    max_pages: int,
    page_size: int,
    max_relationships: int,
    reported_count: int | None,
) -> dict:
    usernames: set[str] = set()
    seen_cursors: set[str] = set()
    cursor = None
    has_more = None
    error = None
    pages = 0
    truncated = False
    url = f"{ORIGIN}/api/v1/friendships/{profile_id}/{direction}/"
    for _ in range(max_pages):
        params: dict[str, int | str] = {"count": min(page_size, max_relationships - len(usernames))}
        if cursor:
            params["max_id"] = cursor
        try:
            body = client.get_json(
                url,
                query_type=f"public_profile_{direction}",
                cookies={},
                headers={"Accept": "application/json", "X-IG-App-ID": "936619743392459"},
                params=params,
                timeout=(5, 12),
            )
        except (InstagramRequestFailure, requests.RequestException) as exc:
            error = getattr(exc, "error_code", "request_failed")
            break
        rows = body.get("users")
        if body.get("status", "ok") != "ok" or not isinstance(rows, list):
            error = "relationship_payload_unavailable"
            break
        pages += 1
        for row in rows:
            handle = row.get("username") if isinstance(row, dict) else None
            if not isinstance(handle, str) or not USERNAME.fullmatch(handle.lower()):
                truncated = True
                continue
            username = handle.lower()
            if username in usernames:
                continue
            if len(usernames) == max_relationships:
                truncated = True
                break
            usernames.add(username)
        cursor = str(body.get("next_max_id") or "").strip()
        has_more = bool(cursor or body.get("has_more") or body.get("big_list"))
        if cursor and cursor in seen_cursors:
            error = "pagination_did_not_advance"
            break
        if not cursor or len(usernames) == max_relationships:
            break
        seen_cursors.add(cursor)
    capture = {
        "complete": error is None and not truncated and has_more is False and reported_count == len(usernames),
        "has_more": has_more,
        "pages_fetched": pages,
    }
    if pages:
        capture["usernames"] = sorted(usernames)
    if error:
        capture["error"] = error
    return capture


def collect_public_lists(
    accounts: list[str],
    directions: tuple[str, ...],
    *,
    max_pages: int,
    page_size: int,
    max_relationships: int,
) -> dict[str, dict]:
    captures: dict[str, dict] = {account: {} for account in accounts}
    blocked_directions: dict[str, str] = {}
    rate_limited = False
    with requests.Session() as session:
        # A fresh session cannot inherit .netrc credentials, proxies or saved browser state.
        session.trust_env = False
        session.headers["Accept-Language"] = "en-US,en;q=0.9"
        client = InstagramRequestClient(session=session)
        for account in accounts:
            profile_id = None
            counts: dict[str, str] = {}
            profile_error = "invalid_public_profile"
            if USERNAME.fullmatch(account) and not rate_limited:
                try:
                    profile = session.get(f"{ORIGIN}/{account}/", timeout=(5, 12), allow_redirects=False)
                    if profile.status_code == 200:
                        profile_id, counts = _profile_metadata(profile.text, account)
                        profile_error = "profile_id_unavailable"
                    else:
                        profile_error = f"profile_http_{profile.status_code}"
                        rate_limited = profile.status_code == 429
                except requests.RequestException:
                    profile_error = "profile_request_failed"
            for direction in directions:
                label = counts.get(direction)
                count = _reported_count(label)
                record = {
                    "observed_at": datetime.now(UTC).isoformat(),
                    "reported_count": count,
                    "displayed_count": label,
                    "complete": False,
                }
                if rate_limited:
                    record["error"] = "rate_limited"
                elif count == 0:
                    record.update(usernames=[], complete=True, has_more=False)
                elif not profile_id:
                    record["error"] = profile_error
                elif direction in blocked_directions:
                    record["skipped_after"] = blocked_directions[direction]
                else:
                    record.update(
                        _list_capture(
                            client,
                            profile_id,
                            direction,
                            max_pages=max_pages,
                            page_size=page_size,
                            max_relationships=max_relationships,
                            reported_count=count,
                        )
                    )
                    failure = record.get("error")
                    if failure in LIST_STOPS:
                        label = "authentication_required" if failure != "forbidden" else "access_forbidden"
                        blocked_directions[direction] = record["error"] = label
                    rate_limited = failure == "rate_limited"
                captures[account][direction] = record
    return captures
