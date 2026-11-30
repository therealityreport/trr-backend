"""Native comment pages, offline replay, and fenced incremental persistence.

The source callback owns transport and credentials. Its observer runs before any
transport DTO parsing; only sealed, allowlisted evidence enters this module.
A page receipt is progress, never proof that an entire post was observed.
"""

from __future__ import annotations

import json
import math
import re
import time
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Literal, Protocol, TypedDict
from uuid import uuid4

from psycopg2.extras import RealDictCursor

from trr_backend.ingestion.authenticated_relay_contract import (
    AUTH_RELAY_FAMILY,
    BINDING_KEYS,
    continuation_matches,
    valid_provenance,
)
from trr_backend.ingestion.callable_attributes import with_attributes
from trr_backend.ingestion.canonical import normalize_comment_source, write_comments
from trr_backend.ingestion.comment_checkpoints import compact_page_checkpoint, page_progress_matches
from trr_backend.ingestion.domain import (
    Conflict,
    Failure,
    LostOwnership,
    Outcome,
    RunIntent,
    Stage,
    stable_json,
    utc_timestamp,
)
from trr_backend.ingestion.evidence import Evidence
from trr_backend.ingestion.persistence import Store
from trr_backend.socials.instagram.post_normalizer import InstagramComment

COMMENT_PARSER_VERSION = "instagram-comments-v1"
_CONNECTIONS = (
    "edge_media_to_parent_comment",
    "edge_media_to_comment",
    "xdt_api__v1__media__media_id__comments__connection",
    "xdt_api__v1__media__media_id__comments__parent_comment_id__child_comments__connection",
)
_UNAVAILABLE = frozenset({"deleted", "comments_disabled", "restricted", "media_unavailable"})


class _PageMap(dict):
    """A complete page snapshot with the keys changed by its single owner."""

    def __init__(self, previous):
        super().__init__(previous)
        self.previous = previous
        self.changed = set()

    def __setitem__(self, key, value):
        self.changed.add(key)
        super().__setitem__(key, value)

    def pop(self, key, *default):
        self.changed.add(key)
        return super().pop(key, *default)


def _checkpoint_delta(previous, current):
    """Send changed entries only; PostgreSQL still stores full atomic snapshots."""

    def changes(before, after, excluded=()):
        if isinstance(after, _PageMap) and after.previous is before:
            return (
                sorted(key for key in after.changed if key in before and key not in after),
                stable_json(
                    {
                        key: after[key]
                        for key in after.changed
                        if key in after and (key not in before or before[key] != after[key])
                    }
                ),
            )
        return (
            sorted(set(before) - set(after) - set(excluded)),
            stable_json(
                {
                    key: value
                    for key, value in after.items()
                    if key not in excluded and (key not in before or before[key] != value)
                }
            ),
        )

    old, new = previous.get("comment_pages") or {}, current["comment_pages"]
    return (
        *changes(previous, current, ("comment_pages",)),
        *changes(old, new, ("observed", "lanes")),
        *changes(old.get("observed") or {}, new["observed"]),
        *changes(old.get("lanes") or {}, new["lanes"]),
    )


class CommentSourceError(ValueError):
    """Evidence cannot safely prove a comment page."""


class CursorStalledError(CommentSourceError):
    """A retained lane repeated a cursor; an audited root restart is required."""

    failure = Failure("cursor_stalled")


@dataclass(frozen=True)
class CommentPage:
    observed_at: datetime
    comments: tuple[InstagramComment, ...]
    source_payloads: tuple[dict[str, Any], ...]
    parent_comment_id: str | None
    next_cursor: str | None
    exhausted: bool
    expected_count: int | None
    unavailable_reason: str | None = None
    cursor_param: str | None = None
    started_from_root: bool = False
    cursor_provenance: dict[str, Any] | None = None


@dataclass(frozen=True)
class CommentFetchSummary:
    expected_count: int | None = None
    fetch_failed: bool = False
    auth_failed: bool = False
    retryable: bool = False
    top_level_checkpoint: dict[str, Any] | None = None
    reply_checkpoints: tuple[dict[str, Any], ...] = ()
    full_observation: bool = False
    reply_lanes_rejected: tuple[str, ...] = ()
    reply_access_code: str | None = None
    reply_retry_after_seconds: float | None = None
    public_reply_failures: tuple[str, ...] = ()


@dataclass(frozen=True)
class CommentResumeNode:
    """Previously committed native content; never a new source observation."""

    source_payload: dict[str, Any]
    observed_at: datetime


class CommentSource(Protocol):
    def __call__(
        self,
        *,
        shortcode: str,
        checkpoint: dict[str, Any],
        resume_inventory: tuple[CommentResumeNode, ...],
        source_observer: Callable[[str, Mapping[str, Any]], None],
        pre_source_request: Callable[[], None],
    ) -> CommentFetchSummary: ...


def native_child_rejection(payload: Mapping[str, Any]) -> bool:
    """Operation-local native denial; HTTP and authentication guards still win."""
    pending: list[Any] = [payload]
    native_code = False
    while pending:
        value = pending.pop()
        if isinstance(value, list):
            pending.extend(value)
            continue
        if not isinstance(value, Mapping) or any(value.get(key) for key in ("id", "pk", "comment_id", "text")):
            continue
        if any(type(value.get(key)) is int and value[key] >= 300 for key in ("http_status", "status_code")):
            return False
        message = " ".join(str(value.get(key) or "").lower() for key in ("message", "error_message", "error_type"))
        if any(
            value.get(key) for key in ("login_required", "auth_failed", "checkpoint_required", "challenge_required")
        ) or any(
            token in message
            for token in ("login", "checkpoint", "challenge", "unauthorized", "forbidden", "authentication")
        ):
            return False
        native_code = native_code or any(str(value.get(key)) == "1675004" for key in ("code", "error_code"))
        pending.extend(
            value[key]
            for key in ("errors", "error", "extensions", "data", "graphql", "comments", "child_comments", *_CONNECTIONS)
            if key in value
        )
    return native_code or payload.get("reply_access_untrusted") is True


def _reply_access_retry(state, summary, now):
    previous = state.get("reply_access") or {}
    if previous.get("retry_source") == "server_retry_after" and previous.get("next_attempt_at"):
        retry_at = datetime.fromisoformat(previous["next_attempt_at"].replace("Z", "+00:00"))
        if retry_at > now:
            return Failure("reply_access_rejected", retry_at=retry_at)
    attempts = max(0, int(previous.get("attempts") or 0)) + 1
    server_delay = summary.reply_retry_after_seconds
    retry_at = None
    if server_delay is not None and math.isfinite(server_delay) and server_delay >= 0:
        try:
            retry_at = now + timedelta(seconds=server_delay)
        except OverflowError:
            retry_at = datetime.max.replace(tzinfo=UTC)
    state["reply_access"] = {
        "code": summary.reply_access_code or "reply_access_rejected",
        "rejected_at": utc_timestamp(now),
        "attempts": attempts,
        "retry_source": "server_retry_after" if retry_at is not None else None,
        "next_attempt_at": utc_timestamp(retry_at) if retry_at is not None else None,
        "lanes": sorted(set(summary.reply_lanes_rejected)),
    }
    return Failure("reply_access_rejected", retry_at=retry_at)


def _count(value: Any) -> int | None:
    return value if type(value) is int and value >= 0 else None


def comment_page_failure(value: Any) -> tuple[str, float | None] | None:
    """Inspect request envelopes, never ordinary identified comment content."""
    if isinstance(value, list):
        failures = [failure for item in value if (failure := comment_page_failure(item)) is not None]
        return next((item for item in failures if item[0] != "source_incomplete"), failures[0] if failures else None)
    if not isinstance(value, Mapping):
        return None
    if any(value.get(key) for key in ("id", "pk", "comment_id", "text")):
        return None
    status = value.get("status")
    failed = status is not None and (not isinstance(status, str) or status not in {"ok", "success"})
    failed = failed or any(
        value.get(key)
        for key in (
            "error",
            "errors",
            "error_type",
            "auth_failed",
            "login_required",
            "require_login",
            "checkpoint_required",
            "challenge_required",
            "rate_limited",
            "feedback_required",
        )
    )
    codes = [value.get(key) for key in ("status_code", "http_status")]
    for key in ("status_code", "http_status"):
        code = value.get(key)
        if code is not None and (type(code) is not int or code >= 300):
            failed = True
    message = " ".join(
        str(value.get(key) or "").lower()
        for key in (
            "message",
            "error_message",
            "error",
            "errors",
            "error_type",
            "status",
        )
    )
    auth = any(
        value.get(key)
        for key in ("auth_failed", "login_required", "require_login", "checkpoint_required", "challenge_required")
    ) or any(code in (401, 403) for code in codes)
    auth = auth or any(
        marker in message
        for marker in (
            "login_required",
            "login required",
            "checkpoint",
            "challenge_required",
            "unauthorized",
            "forbidden",
            "authentication",
        )
    )
    rate = (
        value.get("rate_limited")
        or value.get("feedback_required")
        or 429 in codes
        or any(
            marker in message
            for marker in (
                "rate_limit",
                "rate limit",
                "too many requests",
                "please wait",
                "feedback_required",
            )
        )
    )
    if rate:
        retry = value.get("retry_after")
        try:
            retry = float(retry) if type(retry) in (int, float) and isinstance(retry, (int, float)) else None
        except OverflowError:
            retry = None
        return "rate_limited", retry if retry is not None and math.isfinite(retry) and retry >= 0 else None
    if auth:
        return "source_auth_failed", None
    if any(
        marker in message
        for marker in (
            "login_required",
            "login required",
            "checkpoint",
            "challenge_required",
            "rate limit",
            "too many requests",
            "please wait",
            "unauthorized",
            "forbidden",
            "feedback_required",
            "authentication",
        )
    ):
        failed = True
    containers = {
        "items",
        "data",
        "graphql",
        "shortcode_media",
        "xdt_shortcode_media",
        "media",
        "comments",
        "child_comments",
        "replies",
        "page_info",
        *_CONNECTIONS,
    }
    nested = comment_page_failure([value[key] for key in containers.intersection(value)])
    return nested or (("source_incomplete", None) if failed else None)


def _find_connection(payload: Mapping[str, Any]) -> tuple[str, Mapping[str, Any]] | None:
    for key in _CONNECTIONS:
        if isinstance(payload.get(key), dict):
            return key, payload[key]
    for key in ("data", "graphql", "shortcode_media", "xdt_shortcode_media", "media"):
        child = payload.get(key)
        if isinstance(child, dict):
            found = _find_connection(child)
            if found is not None:
                return found
    return None


def _native_reply_count(source: Mapping[str, Any], *, strict: bool) -> int | None:
    values = [
        source[key]
        for key in ("child_comment_count", "childCommentCount", "repliesCount", "reply_count", "replies_count")
        if key in source
    ]
    thread = source.get("edge_threaded_comments")
    if isinstance(thread, dict) and "count" in thread:
        values.append(thread["count"])
    if strict and any(value is not None and _count(value) is None for value in values):
        raise CommentSourceError("Native public reply count must be a nonnegative integer or null")
    return max((value for value in values if _count(value) is not None), default=None)


def _node(
    source: Any, parent: str | None = None, *, strict_counts: bool = False, relay_shortcode: str | None = None
) -> dict[str, Any]:
    if not isinstance(source, dict):
        raise CommentSourceError("Comment node is not an object")
    result = dict(source)
    source_type = source.get("source_snapshot_type", "full_comments_scrape")
    if relay_shortcode is not None:
        from trr_backend.socials.instagram.comments_scrapling.fetcher import _RELAY_COAUTHOR_SOURCE_SNAPSHOT_TYPE

        if source_type != _RELAY_COAUTHOR_SOURCE_SNAPSHOT_TYPE or source.get("post_shortcode") != relay_shortcode:
            raise CommentSourceError("Full public Relay comments must identify the selected post and transport")
        cursor = source.get("cursor_payload") or {}
        if not isinstance(cursor, dict):
            raise CommentSourceError("Public Relay comment cursor provenance is malformed")
        result["cursor_payload"] = {**cursor, "source_snapshot_type": source_type}
    elif source_type != "full_comments_scrape":
        raise CommentSourceError("Comment samples cannot become full-comments observations")
    reply_count = _native_reply_count(source, strict=strict_counts)
    if reply_count is not None:
        # Normalize only this extraction view. Retained evidence and the other
        # native aliases keep their original values, including explicit nulls.
        result["child_comment_count"] = reply_count
    if source.get("created_at") is None and source.get("created_at_utc") is not None:
        result["created_at"] = source["created_at_utc"]
    liked = source.get("edge_liked_by")
    if not any(key in source for key in ("comment_like_count", "like_count", "likes")) and isinstance(liked, dict):
        if _count(liked.get("count")) is not None:
            result["comment_like_count"] = liked["count"]
    identity = source.get("comment_id") or source.get("id") or source.get("pk")
    if not isinstance(identity, (str, int)) or isinstance(identity, bool) or not str(identity):
        raise CommentSourceError("Native comment identity is missing")
    if parent:
        existing = source.get("parent_comment_id") or source.get("parent_comment_external_id")
        if existing and str(existing) != parent:
            raise CommentSourceError("Native reply has conflicting parents")
        result["parent_comment_id"] = parent
    children = source.get("replies", source.get("child_comments", source.get("preview_child_comments", [])))
    thread = source.get("edge_threaded_comments")
    if isinstance(thread, dict):
        edges = thread.get("edges")
        if not isinstance(edges, list) or any(not isinstance(edge, dict) or "node" not in edge for edge in edges):
            raise CommentSourceError("Native reply connection is malformed")
        children = [edge["node"] for edge in edges]
    if not isinstance(children, list):
        raise CommentSourceError("Native reply list is malformed")
    result["replies"] = [
        _node(child, str(identity), strict_counts=strict_counts, relay_shortcode=relay_shortcode) for child in children
    ]
    # The supported native Instagram reply topology is one parent level. An
    # explicit reply endpoint/embedded child node is a leaf unless source
    # content itself supplies another child count or connection.
    if (
        parent
        and not strict_counts
        and not any(
            key in result for key in ("child_comment_count", "reply_count", "replies_count", "edge_threaded_comments")
        )
    ):
        result["child_comment_count"] = 0
    result.pop("child_comments", None)
    result["source_snapshot_type"] = "full_comments_scrape"
    return result


def public_relay_comment_write_inputs(
    payloads: Iterable[dict[str, Any]], *, shortcode: str
) -> tuple[tuple[InstagramComment, ...], tuple[dict[str, Any], ...]]:
    """Prepare selected public Relay DTOs for the canonical full comment writer."""
    if not shortcode:
        raise CommentSourceError("Public Relay comment writes require a selected post")
    sources = tuple(_node(payload, strict_counts=True, relay_shortcode=shortcode) for payload in payloads)
    return tuple(normalize_comment_source(source) for source in sources), sources


def parse_comment_evidence(
    evidence: Evidence, *, pinned: bool = False, parser_version: str = COMMENT_PARSER_VERSION
) -> CommentPage:
    """Normalize retained REST/GraphQL pages without any source access.

    Keep native attachment/user fields and graph edges in raw_data; provide the
    explicit reply list required by the independent canonical writer alongside.
    """
    if parser_version != COMMENT_PARSER_VERSION:
        raise CommentSourceError("Requested comment parser version is unavailable")
    payload = evidence.read(pinned=pinned)
    if comment_page_failure(payload):
        raise CommentSourceError("Native comment page contains failed request metadata")
    if payload.get("source_snapshot_type") == "native_rest_list_v1":
        payload = _native_list_page(payload)
    provenance = payload.get("cursor_payload")
    if isinstance(provenance, dict) and provenance.get("adapter_family") not in (
        None,
        "instagram_public_relay",
        AUTH_RELAY_FAMILY,
    ):
        raise CommentSourceError("Native comment evidence uses an unsupported adapter family")
    if isinstance(provenance, dict) and provenance.get("adapter_family") == AUTH_RELAY_FAMILY:
        if not valid_provenance(provenance, parent=payload.get("parent_comment_id") is not None):
            raise CommentSourceError("Authenticated Relay page has invalid cursor provenance")
        provenance = dict(provenance)
    elif isinstance(provenance, dict) and provenance.get("adapter_family") == "instagram_public_relay":
        required = {
            "adapter_family",
            "adapter_version",
            "source",
            "relay_doc_id",
            "relay_friendly_name",
            "sort_order",
            "page_size",
        }
        if (
            not required.issubset(provenance)
            or type(provenance["adapter_version"]) is not int
            or provenance["adapter_version"] != 1
            or provenance["source"] not in {"root", "resume"}
            or any(
                not isinstance(provenance[key], str) or not provenance[key]
                for key in ("relay_doc_id", "relay_friendly_name", "sort_order")
            )
            or type(provenance["page_size"]) is not int
            or not 1 <= provenance["page_size"] <= 50
            or (
                provenance.get("request_cursor") is not None
                and (not isinstance(provenance["request_cursor"], str) or not provenance["request_cursor"])
            )
            or (provenance["source"] == "resume") != (provenance.get("request_cursor") is not None)
        ):
            raise CommentSourceError("Public Relay page has invalid cursor provenance")
        provenance = dict(provenance)
    else:
        provenance = None
    parent = payload.get("parent_comment_id") or payload.get("parent_comment_pk")
    parent = str(parent) if parent is not None else None
    if payload.get("comments_disabled") is True:
        return CommentPage(evidence.captured_at, (), (), parent, None, False, None, "comments_disabled")
    found = _find_connection(payload)
    if found is not None:
        name, connection = found
        if "parent_comment_id__child_comments" in name and not parent:
            raise CommentSourceError("Native child connection requires its parent identity")
        edges = connection.get("edges")
        if not isinstance(edges, list) or any(not isinstance(edge, dict) or "node" not in edge for edge in edges):
            raise CommentSourceError("Native comment connection is malformed")
        nodes = [edge["node"] for edge in edges]
        page_info = connection.get("page_info") or {}
        more = page_info.get("has_next_page")
        cursor = page_info.get("end_cursor") if more is not False else None
        cursor_param = "after" if cursor else None
        expected = _count(connection.get("count"))
    elif any(isinstance(payload.get(key), list) for key in ("comments", "child_comments", "replies")):
        if not parent and any(key in payload for key in ("child_comments", "replies")):
            raise CommentSourceError("Native child page requires its parent identity")
        nodes = payload.get("comments", payload.get("child_comments", payload.get("replies")))
        if parent:
            more = payload.get("has_more_tail_child_comments")
            if payload.get("has_more_head_child_comments") is True:
                more = True
            cursor_keys = (("next_min_child_cursor", "min_id"), ("next_max_child_cursor", "max_id"))
        else:
            more = payload.get("has_more_comments")
            if payload.get("has_more_headload_comments") is True:
                more = True
            cursor_keys = (
                ("cached_comments_cursor", "cached_comments_cursor"),
                ("tao_cursor", "tao_cursor"),
                ("next_max_id", "max_id"),
                ("next_min_id", "min_id"),
                ("bifilter_token", "bifilter_token"),
            )
            if payload.get("has_more_headload_comments") is True and payload.get("has_more_comments") is not True:
                cursor_keys = (cursor_keys[3], cursor_keys[2], cursor_keys[0], cursor_keys[1], cursor_keys[4])
        cursor, cursor_param = next(
            ((payload[key], param) for key, param in cursor_keys if payload.get(key)), (None, None)
        )
        expected = _count(payload.get("comment_count"))
    else:
        raise CommentSourceError("Unsupported native comment evidence (DOM is not a native page)")
    if more is not None and type(more) is not bool:
        raise CommentSourceError("Native pagination flag is not boolean")
    if cursor is not None and not isinstance(cursor, (str, int)):
        raise CommentSourceError("Native cursor is malformed")
    sources = tuple(_node(node, parent, strict_counts=provenance is not None) for node in nodes)
    comments = tuple(normalize_comment_source(node) for node in sources)
    identities: dict[str, str | None] = {}

    def validate(comment: InstagramComment) -> None:
        if comment.comment_id in identities:
            raise CommentSourceError("Duplicate native comment identity within a page")
        identities[comment.comment_id] = comment.parent_comment_id
        for reply in comment.replies:
            validate(reply)

    for comment in comments:
        validate(comment)
    # GraphQL retains its final edge cursor even on an exhausted connection.
    exhausted = more is False and not cursor
    if exhausted:
        cursor_param = None
    return CommentPage(
        evidence.captured_at,
        comments,
        sources,
        parent,
        str(cursor) if cursor else None,
        exhausted,
        expected,
        cursor_param=cursor_param,
        started_from_root=isinstance(payload.get("cursor_payload"), dict)
        and payload["cursor_payload"].get("source") == "root",
        cursor_provenance=provenance,
    )


def _native_list_page(envelope: dict[str, Any]) -> dict[str, Any]:
    """Unwrap retained native list rows without inventing terminal metadata."""
    if set(envelope) - {"source_snapshot_type", "items", "parent_comment_id", "cursor_payload", "status"}:
        raise CommentSourceError("Native list envelope contains unsupported fields")
    items = envelope.get("items")
    if not isinstance(items, list) or any(not isinstance(item, dict) for item in items):
        raise CommentSourceError("Native list envelope requires object entries")
    keys = {
        "comment_count",
        "has_more_comments",
        "has_more_headload_comments",
        "next_min_id",
        "next_max_id",
        "cached_comments_cursor",
        "tao_cursor",
        "bifilter_token",
        "has_more_tail_child_comments",
        "has_more_head_child_comments",
        "next_min_child_cursor",
        "next_max_child_cursor",
    }
    result = {key: value for key, value in envelope.items() if key in {"parent_comment_id", "cursor_payload"}}
    rows = []
    for item in items:
        identity = any(item.get(key) for key in ("id", "pk", "comment_id", "text", "user", "owner"))
        nested = "child_comments" if result.get("parent_comment_id") else "comments"
        if nested in item:
            if not isinstance(item[nested], list):
                raise CommentSourceError("Native list page rows are malformed")
            rows.extend(item[nested])
        elif identity:
            rows.append(item)
        elif not keys.intersection(item):
            raise CommentSourceError("Native list entry has neither identity nor pagination proof")
        for key in keys.intersection(item):
            if item[key] is not None:
                if key in result and result[key] != item[key]:
                    raise CommentSourceError("Native list pagination metadata conflicts")
                result[key] = item[key]
    result["child_comments" if result.get("parent_comment_id") else "comments"] = rows
    return result


def _progress(checkpoint: Mapping[str, Any]) -> dict[str, Any]:
    state = checkpoint.get("comment_pages") or {}
    if not isinstance(state, dict) or state.get("version", 1) != 1:
        raise CommentSourceError("Unsupported comment checkpoint version")
    # Canonical JSON copy prevents fetch callbacks from mutating durable state.
    return json.loads(stable_json(state or {"version": 1, "observed": {}, "lanes": {}, "expected": None}))


def _advance(state: dict[str, Any], page: CommentPage, *, scan_started_at: datetime) -> None:
    provenance = page.cursor_provenance
    if provenance is not None:
        family = provenance["adapter_family"]
        if state.get("adapter_family") not in (None, family) or (
            state["lanes"] and state.get("adapter_family") is None
        ):
            raise CommentSourceError("Comment cursor adapter family changed")
        state["adapter_family"] = family
        state["adapter_version"] = 1
        lane_key = page.parent_comment_id or "__top__"
        previous_lane = state["lanes"].get(lane_key) or {}
        request_cursor = provenance.get("request_cursor")
        if request_cursor:
            previous_cursors = previous_lane.get("cursors") or []
            if (
                previous_lane.get("exhausted")
                or not previous_cursors
                or previous_cursors[-1] != request_cursor
                or (
                    not continuation_matches(previous_lane, provenance, parent=page.parent_comment_id is not None)
                    if family == AUTH_RELAY_FAMILY
                    else any(
                        previous_lane.get(key) != provenance[key]
                        for key in ("relay_doc_id", "relay_friendly_name", "sort_order", "page_size")
                    )
                )
            ):
                raise CommentSourceError("Relay continuation does not match its durable query lane")
        elif page.parent_comment_id:
            # An embedded child cursor has no proved child-query identity. A
            # child root request establishes that binding without replacing the
            # top scan or treating retained inventory as a fresh observation.
            state["lanes"].pop(lane_key, None)
    elif state.get("adapter_family") in {"instagram_public_relay", AUTH_RELAY_FAMILY}:
        raise CommentSourceError("Relay page lacks its cursor provenance")
    if page.started_from_root and not page.parent_comment_id and "__top__" in state["lanes"]:
        # A deliberate root restart begins a fresh observation manifest. Earlier
        # canonical rows and immutable page receipts remain durable; they cannot
        # count as fresh coverage or prevent the new scan's missing lifecycle.
        state.update(observed={}, lanes={}, expected=None)
    if not page.parent_comment_id and "__top__" not in state["lanes"]:
        state["scan_started_at"] = utc_timestamp(scan_started_at)

    def advance_lane(key: str, cursor: str | None, exhausted: bool, param: str | None) -> None:
        # Page preparation shares untouched records with its prior checkpoint.
        # Copy the changed lane and its lists before adding native progress.
        lane: dict[str, Any] = dict(state["lanes"].get(key) or {"cursors": [], "exhausted": False, "repeated": False})
        lane["cursors"] = list(lane.get("cursors") or [])
        lane["cursor_keys"] = list(lane.get("cursor_keys") or [])
        state["lanes"][key] = lane
        seen = lane["cursor_keys"]
        if cursor:
            cursor_key = f"{param}:{cursor}"
            if cursor_key in seen:
                lane["repeated"] = True
            else:
                seen.append(cursor_key)
                lane["cursors"].append(cursor)
        lane["cursor_param"] = param
        lane["exhausted"] = exhausted

    advance_lane(page.parent_comment_id or "__top__", page.next_cursor, page.exhausted, page.cursor_param)
    if provenance is not None:
        lane = state["lanes"][page.parent_comment_id or "__top__"]
        lane.update(
            {key: provenance[key] for key in ("relay_doc_id", "relay_friendly_name", "sort_order", "page_size")}
        )
        if provenance["adapter_family"] == AUTH_RELAY_FAMILY:
            lane.update({key: provenance[key] for key in BINDING_KEYS})
        if page.parent_comment_id and page.expected_count is not None and page.parent_comment_id in state["observed"]:
            parent = dict(state["observed"][page.parent_comment_id])
            parent["expected_replies"] = max(parent.get("expected_replies") or 0, page.expected_count)
            state["observed"][page.parent_comment_id] = parent
    if page.started_from_root:
        state["lanes"][page.parent_comment_id or "__top__"]["started_from_root"] = True
    if page.expected_count is not None and not page.parent_comment_id:
        state["expected"] = page.expected_count

    def visit(comment: InstagramComment, source: dict[str, Any], *, native_reply: bool = False) -> None:
        thread = source.get("edge_threaded_comments")
        if isinstance(thread, dict) and not state["lanes"].get(comment.comment_id, {}).get("relay_doc_id"):
            info = thread.get("page_info") or {}
            from trr_backend.socials.instagram.comments_scrapling.fetcher import native_embedded_reply_complete

            complete = native_embedded_reply_complete(source)
            cursor = info.get("end_cursor") if not complete else None
            advance_lane(comment.comment_id, str(cursor) if cursor else None, complete, "after" if cursor else None)
            state["lanes"][comment.comment_id]["embedded_complete"] = complete
        previous = state["observed"].get(comment.comment_id)
        parent = comment.parent_comment_id
        if previous and previous["parent"] != parent:
            raise CommentSourceError("One post-scoped comment changed parent")
        expected = _count(source.get("child_comment_count", source.get("reply_count", source.get("replies_count"))))
        state["observed"][comment.comment_id] = {
            "parent": parent,
            "expected_replies": expected if expected is not None else (previous or {}).get("expected_replies"),
        }
        if provenance is not None and native_reply:
            nested = bool(source["replies"]) or isinstance(thread, dict)
            counts = [
                source[key]
                for key in ("child_comment_count", "childCommentCount", "reply_count", "replies_count", "repliesCount")
                if key in source
            ]
            # Native depth-one reply endpoints/edges prove leaf topology even
            # when their optional child-count field is null. Keep that field
            # unknown; the topology proof is separate from a numeric count.
            state["observed"][comment.comment_id]["native_reply_leaf"] = not nested and all(
                value is None or (type(value) is int and value == 0) for value in counts
            )
            if nested or any(type(value) is int and value > 0 for value in counts):
                state["observed"][comment.comment_id]["unsupported_reply_topology"] = True
        for child, raw in zip(comment.replies, source["replies"], strict=True):
            visit(child, raw, native_reply=True)

    for comment, source in zip(page.comments, page.source_payloads, strict=True):
        visit(comment, source, native_reply=page.parent_comment_id is not None)


def _valid_source_summary(summary: CommentFetchSummary) -> bool:
    return not (
        summary.fetch_failed
        or summary.public_reply_failures
        or summary.reply_lanes_rejected
        or summary.auth_failed
        or summary.retryable
        or summary.top_level_checkpoint
        or summary.reply_checkpoints
    )


def _scan_cutoff(state: Mapping[str, Any], *, captured_at: datetime) -> datetime | None:
    value = state.get("scan_started_at")
    if not isinstance(value, str):
        return None
    try:
        started = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if started.utcoffset() is None or started > captured_at:
        return None
    return started.astimezone(UTC)


class CommentSettlement(TypedDict):
    basis: Literal["count_parity", "public_native_exhaustion"]
    expected_total: int
    observed_total: int
    count_gap: int


def _settlement(state: dict[str, Any], summary: CommentFetchSummary) -> CommentSettlement | None:
    if summary.public_reply_failures or not summary.full_observation or not _valid_source_summary(summary):
        return None
    expected = summary.expected_count if summary.expected_count is not None else state["expected"]
    if _count(expected) is None:
        return None
    top = state["lanes"].get("__top__", {})
    if not top.get("exhausted") or any(lane.get("repeated") for lane in state["lanes"].values()):
        return None
    observed_total = len(state["observed"])
    # A stale low native counter is a discrepancy, never count parity. In
    # particular it cannot authorize marking other saved rows missing.
    if observed_total > expected:
        return None
    count_gap = max(expected - observed_total, 0)
    if count_gap and not (
        state.get("adapter_family") == "instagram_public_relay"
        and state.get("adapter_version") == 1
        and top.get("started_from_root") is True
        and top.get("exhausted") is True
    ):
        return None
    child_counts = Counter(item["parent"] for item in state["observed"].values())
    for identity, observed in state["observed"].items():
        # Unknown counts remain unknown. A separate native leaf or complete
        # public reply-lane proof can satisfy topology without inventing a count.
        count = observed["expected_replies"]
        lane = state["lanes"].get(identity)
        if observed.get("unsupported_reply_topology"):
            return None
        if count is None:
            root_exhausted = (
                state.get("adapter_family") in {"instagram_public_relay", AUTH_RELAY_FAMILY}
                and state.get("adapter_version") == 1
                and lane is not None
                and lane.get("started_from_root") is True
                and lane.get("exhausted") is True
                and all(lane.get(key) for key in ("relay_doc_id", "relay_friendly_name", "sort_order"))
                and (
                    bool(lane.get("page_size"))
                    or (state.get("adapter_family") == AUTH_RELAY_FAMILY and lane.get("page_size") is None)
                )
            )
            if not observed.get("native_reply_leaf") and not root_exhausted:
                return None
        elif child_counts[identity] < count:
            return None
        if lane is not None and not lane.get("exhausted"):
            return None
    return {
        "basis": "public_native_exhaustion" if count_gap else "count_parity",
        "expected_total": expected,
        "observed_total": observed_total,
        "count_gap": count_gap,
    }


def _complete(state: dict[str, Any], summary: CommentFetchSummary) -> bool:
    return _settlement(state, summary) is not None


class CommentActivity:
    def __init__(
        self,
        store: Store,
        fetch_source: CommentSource | None = None,
        *,
        writer: Callable = write_comments,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ):
        self.store, self.fetch_source, self.writer, self.clock = store, fetch_source, writer, clock

    def execute(
        self,
        *,
        run_id: str,
        account: str,
        generation: int,
        target_key: str,
        owner_token: str,
        post_id: str,
        checkpoint: dict[str, Any] | None = None,
        fetch: CommentSource | None = None,
        metadata_writes_enabled: bool = True,
        assignment: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not post_id:
            raise ValueError("A canonical parent post must be loaded before source requests")
        source = fetch or self.fetch_source
        if source is None:
            raise ValueError("An explicit comment source callback is required")
        owned = {
            "run_id": run_id,
            "account": account,
            "generation": generation,
            "stage": Stage.COMMENTS,
            "target_key": target_key,
            "owner_token": owner_token,
        }
        target = self.store.acquire(**owned)
        current_checkpoint = dict(target["checkpoint"])
        checkpoint_hash = None
        if checkpoint is not None and checkpoint != current_checkpoint:
            raise Conflict("Supplied checkpoint differs from durable comment progress")
        with self.store.transaction() as conn, conn.cursor() as cur:
            cur.execute("select shortcode from social.instagram_posts where id=%s", (post_id,))
            post = cur.fetchone()
            if not post or post[0] != target_key:
                raise Conflict("Canonical parent post does not match the comment target shortcode")
        attempt_started_at = datetime.fromisoformat(utc_timestamp(self.clock()))
        state = _progress(current_checkpoint)
        repeated_lanes = {key for key, lane in state["lanes"].items() if lane.get("repeated")}
        from trr_backend.ingestion.reply_context import check_execution_budget, source_deadline

        check_execution_budget()
        resume_inventory, retained = self._resume_inventory(owned, state)
        check_execution_budget()

        def observe(kind: str, payload: Mapping[str, Any]) -> None:
            from trr_backend.socials.instagram.comments_scrapling.reply_http import response_observed_at

            if kind == "public_post_counts":
                from trr_backend.socials.instagram.comment_counts import observations_from_raw
                from trr_backend.socials.instagram.comments_scrapling.facebook_observation import (
                    persist_public_post_count_observations,
                )
                from trr_backend.socials.instagram.permalink_metadata import _shortcode_to_media_id

                if (
                    payload.get("shortcode") != target_key
                    or payload.get("pk") != _shortcode_to_media_id(target_key)
                    or payload.keys()
                    - {
                        "shortcode",
                        "pk",
                        "comment_count",
                        "commentsCount",
                        "edge_media_to_comment",
                        "fb_comment_count",
                        "fbCommentCount",
                    }
                ):
                    raise CommentSourceError("Public permalink count evidence does not match the comments target")
                evidence = Evidence.capture(
                    source_identity=f"instagram:comments:{target_key}:{kind}",
                    captured_at=response_observed_at.get() or self.clock(),
                    parser_version="instagram-public-post-counts-v1",
                    payload=dict(payload),
                )
                counts = observations_from_raw(
                    evidence.read(pinned=True),
                    observed_at=evidence.captured_at,
                    source_surface="instagram_post_details",
                )
                observed = {key: value for key, value in counts.items() if value["value"] is not None}
                if not observed:
                    raise CommentSourceError("Public permalink count evidence has no observed counters")
                with self._observation_transaction(
                    owned, evidence, current_checkpoint, checkpoint_hash, require_selected_post=True
                ) as transaction:
                    persist_public_post_count_observations(
                        transaction.connection, post_id=post_id, observations=observed
                    )
                if (reported := counts["post_reported_count"]["value"]) is not None:
                    state["expected"] = reported
                return

            if kind not in {"comments_api", "graphql_comments", "graphql_replies", "graphql_preview"}:
                raise CommentSourceError("Unsupported source comment page kind")
            retained_payload = dict(payload)
            rejected_reply = kind == "graphql_replies" and native_child_rejection(payload)
            if comment_page_failure(payload) or rejected_reply:
                # Error messages are intentionally outside the evidence allowlist.
                # Preserve a fixed failed-request fact so offline replay cannot
                # discard that rejection while retaining terminal pagination.
                retained_payload["status"] = "fail"
            evidence = Evidence.capture(
                source_identity=f"instagram:comments:{target_key}:{kind}",
                captured_at=response_observed_at.get() or self.clock(),
                parser_version=COMMENT_PARSER_VERSION,
                payload=retained_payload,
            )
            if (
                self.writer is write_comments
                and getattr(self.store.retain_evidence, "__func__", None) is Store.retain_evidence
                and kind != "graphql_preview"
                and not (comment_page_failure(payload) or rejected_reply)
            ):
                with self._observation_transaction(owned, evidence, current_checkpoint, checkpoint_hash) as transaction:
                    process(kind, payload, evidence, transaction.evidence_id, rejected_reply, transaction)
            else:
                evidence_id = self.store.retain_evidence(**owned, evidence=evidence)
                process(kind, payload, evidence, evidence_id, rejected_reply)

        def process(kind, payload, evidence, evidence_id, rejected_reply, transaction=None):
            nonlocal current_checkpoint, state, retained, checkpoint_hash
            from trr_backend.ingestion.reply_failures import (
                RetainedPublicReplyFailureError,
                isolated_reply_failure,
                record_failure,
            )

            if isolated_reply_failure(kind, payload):
                failures = dict(current_checkpoint.get("public_reply_failures") or {})
                parent = payload["parent_comment_id"]
                failures[parent] = record_failure(
                    failures.get(parent),
                    payload=payload,
                    evidence=evidence,
                    evidence_id=evidence_id,
                    owner_generation=target["owner_generation"],
                    now=self.clock(),
                )
                next_checkpoint = {**current_checkpoint, "public_reply_failures": failures}
                checkpoint_hash = self._persist_reply_failure(
                    owned,
                    expected_checkpoint=current_checkpoint,
                    checkpoint=next_checkpoint,
                    owner_generation=target["owner_generation"],
                    expected_checkpoint_hash=checkpoint_hash,
                )
                current_checkpoint = next_checkpoint
                raise RetainedPublicReplyFailureError(parent)
            if rejected_reply:
                return
            # Preview samples remain retained but cannot become full-comments rows.
            if kind == "graphql_preview":
                return
            page = parse_comment_evidence(evidence, pinned=True)
            # These records contain native IDs/counts, not mutable source DTOs.
            # _advance replaces changed records; copying the two maps avoids a
            # JSON round-trip of every prior comment for each empty reply page.
            updated = {**state, "observed": _PageMap(state["observed"]), "lanes": _PageMap(state["lanes"])}
            from trr_backend.ingestion.lane_restart import pending_restarts

            restarts = dict(pending_restarts(current_checkpoint))
            lane_key = page.parent_comment_id or "__top__"
            restarted = restarts.get(lane_key)
            if restarted:
                if not page.started_from_root:
                    raise CommentSourceError("Authorized lane restart must begin at its root")
                if page.parent_comment_id:
                    # A new child root must prove its own inventory, while the
                    # committed rows/evidence from the old scan stay retained.
                    updated["observed"] = {
                        key: value
                        for key, value in updated["observed"].items()
                        if value["parent"] != page.parent_comment_id
                    }
            _advance(updated, page, scan_started_at=attempt_started_at)
            access = updated.get("reply_access")
            if access and page.parent_comment_id and page.exhausted:
                remaining = [identity for identity in access["lanes"] if identity != page.parent_comment_id]
                if remaining:
                    updated["reply_access"] = {**access, "lanes": remaining}
                else:
                    updated.pop("reply_access")
            if not page.parent_comment_id and (page.started_from_root or "__top__" not in state["lanes"]):
                updated["scan_root_evidence_id"] = evidence_id
            next_checkpoint = {**current_checkpoint, "comment_pages": updated}
            if page.parent_comment_id and current_checkpoint.get("public_reply_failures"):
                failures = dict(current_checkpoint["public_reply_failures"])
                failures.pop(page.parent_comment_id, None)
                next_checkpoint["public_reply_failures"] = failures
            if restarted:
                restarts.pop(lane_key)
                if lane_key == "__top__":
                    # The new parent scan supersedes any pending child restart.
                    restarts = {}
                next_checkpoint["public_lane_restarts"] = restarts
                next_checkpoint["public_lane_restart_history"] = [
                    *current_checkpoint.get("public_lane_restart_history", []),
                    {**restarted, "root_evidence_id": evidence_id, "committed_at": self.clock().isoformat()},
                ]
            diagnostics = dict(current_checkpoint.get("worker_diagnostics") or {})
            legacy_code = current_checkpoint.get("last_error_code")
            if legacy_code and not diagnostics.get("last_failure"):
                diagnostics["last_failure"] = {
                    "code": legacy_code
                    if isinstance(legacy_code, str) and re.fullmatch(r"[a-z][a-z0-9_]{0,79}", legacy_code)
                    else "activity_failed",
                    "exception_class": "UnknownError",
                    "category": "unknown",
                    "observed_at": None,
                    "owner_generation": None,
                }
            diagnostics["last_successful_page_at"] = evidence.captured_at.isoformat()
            diagnostics["last_successful_owner_generation"] = target["owner_generation"]
            if diagnostics.get("last_failure") or current_checkpoint.get("last_error_code"):
                diagnostics["committed_pages_since_failure"] = (
                    int(diagnostics.get("committed_pages_since_failure", 0)) + 1
                )
            next_checkpoint["worker_diagnostics"] = diagnostics
            checkpoint_hash = self._persist_page(
                owned,
                post_id=post_id,
                evidence=evidence,
                evidence_id=evidence_id,
                page=page,
                expected_checkpoint=current_checkpoint,
                expected_checkpoint_hash=checkpoint_hash,
                checkpoint=next_checkpoint,
                metadata_writes_enabled=metadata_writes_enabled,
                assignment=assignment,
                **({"page_transaction": transaction} if transaction is not None else {}),
            )
            # Delta metadata must not retain a chain of full earlier snapshots.
            for key in ("observed", "lanes"):
                if isinstance(updated[key], _PageMap):
                    updated[key].previous = None
            current_checkpoint, state = next_checkpoint, updated
            retained = (evidence_id, evidence, page)
            if state.get("adapter_family") in {"instagram_public_relay", AUTH_RELAY_FAMILY}:
                changed_lanes = state["lanes"].changed if isinstance(state["lanes"], _PageMap) else state["lanes"]
                for key in changed_lanes:
                    if state["lanes"].get(key, {}).get("repeated"):
                        repeated_lanes.add(key)
                    else:
                        repeated_lanes.discard(key)
                repeated_lanes.difference_update({key for key in repeated_lanes if key not in state["lanes"]})
                if repeated_lanes.difference(current_checkpoint.get("public_lane_restarts", {})):
                    raise CursorStalledError("Comment lane has a repeated cursor")

        def pre_source_request():
            return self.store.check_owner(**owned, record_request=True)

        # The production source gate can fence ownership and count its permit
        # atomically after cooldown admission. Older/custom sources keep the
        # ordinary callback above.
        in_transaction = with_attributes(
            lambda conn: self.store.check_owner(**owned, record_request=True, connection=conn),
            release_in_transaction=lambda conn, permit: self.store.release_unsent_request(
                **owned, permit=permit, connection=conn
            ),
        )
        if type(self.store) is Store:
            with_attributes(
                in_transaction,
                finalize_in_transaction=lambda conn, sql, params: self.store.finalize_request_admission(
                    **owned, connection=conn, lane_update=sql, lane_params=params
                ),
            )
        with_attributes(
            pre_source_request,
            in_transaction=in_transaction,
            run_id=run_id,
            run_generation=generation,
            owner_generation=target["owner_generation"],
            observation_clock=self.clock,
        )
        # Observation clocks may be controlled for replay. Reservation expiry is
        # physical wall time; leave two seconds to cancel and reap HTTP tasks.
        expires = target.get("owner_expires_at")
        if expires is not None:
            remaining = (expires - datetime.now(UTC)).total_seconds() - 2
            with_attributes(pre_source_request, deadline=time.monotonic() + max(0, remaining))
        bounded_deadline = source_deadline(getattr(pre_source_request, "deadline", None))
        if bounded_deadline is not None:
            with_attributes(pre_source_request, deadline=bounded_deadline)
        summary = source(
            shortcode=target_key,
            checkpoint=json.loads(stable_json(current_checkpoint)),
            resume_inventory=resume_inventory,
            source_observer=observe,
            pre_source_request=pre_source_request,
        )
        if not isinstance(summary, CommentFetchSummary):
            raise TypeError("Comment source must return a typed CommentFetchSummary")
        recovery = current_checkpoint.get("public_recovery") or {}
        original_expected = (recovery.get("baseline") or {}).get("expected_total")
        if type(original_expected) is int:
            summary = replace(summary, expected_count=max(original_expected, summary.expected_count or 0))
        if (
            summary.reply_lanes_rejected
            and not summary.fetch_failed
            and not summary.auth_failed
            and state["lanes"].get("__top__", {}).get("exhausted")
        ):
            failure = _reply_access_retry(state, summary, self.clock())
            current_checkpoint = {**current_checkpoint, "comment_pages": state}
            self.store.checkpoint_failure(**owned, failure=failure, checkpoint=current_checkpoint, requests=0)
            return {
                "outcome": Outcome.UNRESOLVED.value,
                "checkpoint": current_checkpoint,
                "complete": False,
                "failure": failure,
            }
        if current_checkpoint.get("public_reply_failures"):
            return {"outcome": Outcome.UNRESOLVED.value, "checkpoint": current_checkpoint, "complete": False}
        if retained is None:
            return {"outcome": Outcome.UNRESOLVED.value, "checkpoint": current_checkpoint, "complete": False}
        evidence_id, evidence, page = retained
        if not _valid_source_summary(summary):
            return {"outcome": Outcome.UNRESOLVED.value, "checkpoint": current_checkpoint, "complete": False}
        if page.unavailable_reason in _UNAVAILABLE and not state["observed"]:
            receipt = self.store.commit_target(
                **owned,
                observed_at=evidence.captured_at,
                evidence_id=evidence_id,
                outcome=Outcome.UNAVAILABLE,
                write_canonical=lambda conn: {"post_id": post_id, "reason": page.unavailable_reason},
            )
            return {"outcome": Outcome.UNAVAILABLE.value, "checkpoint": current_checkpoint, "receipt": receipt}
        scan_cutoff = _scan_cutoff(state, captured_at=evidence.captured_at)
        settlement = _settlement(state, summary)
        if scan_cutoff is None or settlement is None:
            return {"outcome": Outcome.UNRESOLVED.value, "checkpoint": current_checkpoint, "complete": False}

        state = {**state, "settlement": settlement}
        current_checkpoint = {**current_checkpoint, "comment_pages": state}

        def finish(conn):
            # Native public exhaustion can still leave a known count gap. It
            # cannot prove that unseen saved comments disappeared. Only count
            # parity may reconcile missing rows, using the original scan cutoff.
            if settlement["count_gap"] == 0 and not recovery.get("preserve_saved_rows"):
                from trr_backend.socials.instagram.comment_counts import comment_source_snapshot_type_sql

                with conn.cursor() as cur:
                    cur.execute(
                        f"""update social.instagram_comments as c set is_missing=true,missing_at=%s
                        where post_id=%s and not (comment_id=any(%s)) and scraped_at<=%s
                        and {comment_source_snapshot_type_sql("c")} <> 'listing_inline_sample'
                        and not is_missing""",
                        (evidence.captured_at, post_id, list(state["observed"]), scan_cutoff),
                    )
            return {"post_id": post_id, "observed_comment_ids": sorted(state["observed"]), "settlement": settlement}

        receipt = self.store.commit_target(
            **owned,
            observed_at=evidence.captured_at,
            evidence_id=evidence_id,
            write_canonical=finish,
            checkpoint=current_checkpoint,
        )
        return {
            "outcome": Outcome.COMMITTED.value,
            "checkpoint": current_checkpoint,
            "complete": True,
            "receipt": receipt,
        }

    def _resume_inventory(
        self, owned: dict[str, Any], state: dict[str, Any]
    ) -> tuple[tuple[CommentResumeNode, ...], tuple[str, Evidence, CommentPage] | None]:
        if not state["lanes"]:
            return (), None
        root_id = state.get("scan_root_evidence_id")
        with self.store.transaction() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            page_args = [owned["run_id"], owned["target_key"]]
            root_filter = ""
            if root_id:
                cur.execute(
                    """select committed_at,page_id from social.instagram_ingestion_comment_pages
                    where run_id=%s and target_key=%s and stage='comments' and evidence_id::text=%s""",
                    (owned["run_id"], owned["target_key"], root_id),
                )
                root = cur.fetchone()
                if root is None:
                    raise CommentSourceError("Durable scan root lacks committed evidence")
                root_filter = "and (p.committed_at,p.page_id)>=(%s,%s)"
                page_args.extend((root["committed_at"], root["page_id"]))
            cur.execute(
                f"""select e.evidence_id,e.source_identity,e.captured_at,e.parser_version,
                e.payload,e.content_hash,e.schema_version from social.instagram_ingestion_comment_pages p
                join social.instagram_ingestion_evidence e using(evidence_id,run_id,stage,target_key)
                where p.run_id=%s and p.target_key=%s and p.stage='comments' {root_filter}
                order by p.committed_at,p.page_id""",
                page_args,
            )
            pages = cur.fetchall()
            final_checkpoint = {}
            if pages:
                cur.execute(
                    """select checkpoint from social.instagram_ingestion_comment_pages
                    where run_id=%s and target_key=%s and stage='comments' and evidence_id=%s""",
                    (owned["run_id"], owned["target_key"], pages[-1]["evidence_id"]),
                )
                final_checkpoint = cur.fetchone()["checkpoint"]
        from trr_backend.ingestion.reply_context import check_execution_budget, execution_deadline

        bounded_execution = execution_deadline.get() is not None
        nodes: dict[str, CommentResumeNode] = {}
        proof = None
        for row in pages:
            if bounded_execution:
                check_execution_budget()
            retained = Evidence(
                source_identity=row["source_identity"],
                captured_at=row["captured_at"],
                parser_version=row["parser_version"],
                payload_json=row["payload"],
                content_hash=row["content_hash"],
                schema_version=row["schema_version"],
            )
            page = parse_comment_evidence(retained, pinned=True)
            proof = (str(row["evidence_id"]), retained, page)
            if page.started_from_root and not page.parent_comment_id:
                nodes.clear()

            def visit(comment: InstagramComment, raw: dict[str, Any], observed_at: datetime = page.observed_at) -> None:
                identity = comment.comment_id
                if identity in state["observed"]:
                    if state["observed"][identity]["parent"] != comment.parent_comment_id:
                        raise CommentSourceError("Retained resume inventory changed parent identity")
                    payload = dict(raw, parent_comment_id=comment.parent_comment_id)
                    for key in ("replies", "child_comments", "preview_child_comments", "edge_threaded_comments"):
                        payload.pop(key, None)
                    count = state["observed"][identity]["expected_replies"]
                    if count is not None:
                        payload["child_comment_count"] = count
                    nodes[identity] = CommentResumeNode(payload, observed_at)
                for child, source in zip(comment.replies, raw["replies"], strict=True):
                    visit(child, source)

            for comment, raw in zip(page.comments, page.source_payloads, strict=True):
                visit(comment, raw)
        # Reply retry administration is written when releasing a target, outside
        # the atomic native-page receipt. Every page-derived field must still
        # match its committed proof, whether a legacy snapshot or compact hash.
        if set(nodes) != set(state["observed"]) or not pages or not page_progress_matches(final_checkpoint, state):
            raise CommentSourceError("Durable comment inventory lacks matching committed page proof")
        return tuple(nodes[key] for key in sorted(nodes)), proof

    def _lock_checkpoint(self, cur, owned, expected_checkpoint, expected_checkpoint_hash):
        if expected_checkpoint_hash is not None and not re.fullmatch(r"[a-f0-9]{64}", expected_checkpoint_hash):
            raise ValueError("Invalid committed checkpoint hash")
        projection = (
            "owner_generation,checkpoint"
            if expected_checkpoint_hash is None
            else ("owner_generation,encode(sha256(convert_to(checkpoint::text,'UTF8')),'hex') as checkpoint_hash")
        )
        cur.execute(
            f"""select {projection} from social.instagram_ingestion_targets
            where run_id=%s and stage='comments' and target_key=%s and owner_token=%s
            and owner_started_at is not null and owner_expires_at>clock_timestamp()
            and outcome='unresolved' for update""",
            (owned["run_id"], owned["target_key"], owned["owner_token"]),
        )
        target = cur.fetchone()
        if not target:
            raise LostOwnership("Comment page writer lost target ownership")
        matches = (
            target["checkpoint"] == expected_checkpoint
            if expected_checkpoint_hash is None
            else (target["checkpoint_hash"] == expected_checkpoint_hash)
        )
        if not matches:
            raise Conflict("Comment checkpoint advanced concurrently")
        return target

    @contextmanager
    def _observation_transaction(self, owned, evidence, checkpoint, checkpoint_hash, *, require_selected_post=False):
        """One fence and commit for evidence/page; failed parsing/writes retain evidence.

        The savepoint starts after immutable source retention. On a failed page,
        only canonical/page/checkpoint work rolls back; the outer transaction
        commits its evidence before the original error propagates. No HTTP or
        sleeps run inside this transaction.
        """
        evidence.read(pinned=True)
        error = None
        with self.store.transaction() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            run = self.store._execution_run(cur, owned["run_id"], owned["account"], shared_fence=True)
            if run["generation"] != owned["generation"] or run["state"] not in {"queued", "running"}:
                raise LostOwnership("Comment observation belongs to a superseded execution")
            if require_selected_post:
                intent = RunIntent.from_payload(run["intent"])
                if (
                    Stage.DETAILS not in intent.selected_tasks
                    or intent.effective_source_profile.access_mode != "public"
                ):
                    raise CommentSourceError("Public permalink counters require a selected public Post Details stage")
            target = self._lock_checkpoint(cur, owned, checkpoint, checkpoint_hash)
            evidence_id = self.store._insert_evidence(
                cur,
                run_id=owned["run_id"],
                stage=Stage.COMMENTS,
                target_key=owned["target_key"],
                evidence=evidence,
                savepoint=True,
            )
            transaction = SimpleNamespace(connection=conn, target=target, evidence_id=evidence_id, persisted=False)
            try:
                yield transaction
            except BaseException as caught:
                if not transaction.persisted:
                    cur.execute("rollback to savepoint retained_comment_page")
                error = caught
        if error is not None:
            raise error.with_traceback(error.__traceback__)

    def _persist_reply_failure(
        self, owned, *, expected_checkpoint, checkpoint, owner_generation, expected_checkpoint_hash=None
    ):
        """Metadata only: no canonical writer, native receipt, or owner release."""
        with self.store.transaction() as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            run = self.store._execution_run(cur, owned["run_id"], owned["account"], shared_fence=True)
            if run["generation"] != owned["generation"] or run["state"] not in {"queued", "running"}:
                raise LostOwnership("Reply failure belongs to a superseded execution")
            target = self._lock_checkpoint(cur, owned, expected_checkpoint, expected_checkpoint_hash)
            if target["owner_generation"] != owner_generation:
                raise LostOwnership("Reply failure writer lost target ownership")
            cur.execute(
                """update social.instagram_ingestion_targets set checkpoint=%s::jsonb
                where run_id=%s and stage='comments' and target_key=%s
                returning encode(sha256(convert_to(checkpoint::text,'UTF8')),'hex') as checkpoint_hash""",
                (stable_json(checkpoint), owned["run_id"], owned["target_key"]),
            )
            if cur.rowcount != 1:
                raise LostOwnership("Reply failure checkpoint was not retained")
            return cur.fetchone()["checkpoint_hash"]

    def _persist_page(
        self,
        owned: dict[str, Any],
        *,
        post_id: str,
        evidence: Evidence,
        evidence_id: str,
        page: CommentPage,
        expected_checkpoint: dict[str, Any],
        checkpoint: dict[str, Any],
        metadata_writes_enabled: bool,
        assignment: Mapping[str, Any] | None,
        expected_checkpoint_hash: str | None = None,
        page_transaction=None,
    ) -> str:
        """Canonical page, receipt and checkpoint share Store's lock/fence order."""
        page_scope: AbstractContextManager[Any] = (
            nullcontext(page_transaction.connection) if page_transaction is not None else self.store.transaction()
        )
        with page_scope as conn, conn.cursor(cursor_factory=RealDictCursor) as cur:
            if page_transaction is not None:
                target = page_transaction.target
            else:
                if self.writer is write_comments:
                    # The production writer changes only post-scoped comment rows.
                    # Arbitrary custom writers may update the run and must retain
                    # an exclusive fence rather than upgrade a shared row lock.
                    run = self.store._execution_run(cur, owned["run_id"], owned["account"], shared_fence=True)
                else:
                    run = self.store._run(cur, owned["run_id"], owned["account"])
                if run["generation"] != owned["generation"] or run["state"] not in {"queued", "running"}:
                    raise LostOwnership("Comment page belongs to a superseded execution")
                target = self._lock_checkpoint(cur, owned, expected_checkpoint, expected_checkpoint_hash)
            if page.comments:
                from trr_backend.ingestion.media import invalidate_media_inventory

                # Match media commit's target-before-post lock ordering. The
                # canonical writer takes the shared post advisory/row lock.
                invalidate_media_inventory(cur, owned["run_id"], owned["target_key"])
            identity = self.writer(
                conn,
                run_id=owned["run_id"],
                account=owned["account"],
                post_id=post_id,
                observed_at=evidence.captured_at,
                comments=page.comments,
                source_payloads=page.source_payloads,
                metadata_writes_enabled=metadata_writes_enabled,
                assignment=assignment,
            )
            # Keep resumable target progress full. Immutable receipts reference
            # retained page evidence/canonical identities instead of duplicating
            # the accumulated maps. Canonical write, target update and receipt
            # insertion all commit or roll back together under the same fence.
            if (
                self.writer is write_comments
                and isinstance(checkpoint.get("comment_pages"), dict)
                and all(isinstance(checkpoint["comment_pages"].get(key), dict) for key in ("observed", "lanes"))
            ):
                checkpoint_update = """(checkpoint - %s::text[]) || %s::jsonb ||
                  jsonb_build_object('comment_pages',
                    (coalesce(checkpoint->'comment_pages','{}'::jsonb) - %s::text[]) || %s::jsonb ||
                    jsonb_build_object(
                      'observed',(coalesce(checkpoint#>'{comment_pages,observed}','{}'::jsonb)
                        - %s::text[]) || %s::jsonb,
                      'lanes',(coalesce(checkpoint#>'{comment_pages,lanes}','{}'::jsonb)
                        - %s::text[]) || %s::jsonb))"""
                checkpoint_params = _checkpoint_delta(expected_checkpoint, checkpoint)
                page_checkpoint_sql = "%s::jsonb"
                page_checkpoint_params = (stable_json(compact_page_checkpoint(checkpoint)),)
            else:
                # Custom writers may supply arbitrary checkpoints or mutate
                # their object during the write. Serialize once, after writing.
                checkpoint_update = "%s::jsonb"
                checkpoint_params = (stable_json(checkpoint),)
                page_checkpoint_sql = "progress.checkpoint"
                page_checkpoint_params = ()
            cur.execute(
                """with progress as (
                  update social.instagram_ingestion_targets set checkpoint=__CHECKPOINT_UPDATE__
                  where run_id=%s and stage='comments' and target_key=%s
                  returning checkpoint,encode(sha256(convert_to(checkpoint::text,'UTF8')),'hex') as checkpoint_hash
                ) insert into social.instagram_ingestion_comment_pages
                (page_id,run_id,stage,target_key,owner_generation,evidence_id,observed_at,content_hash,
                 parent_comment_id,next_cursor,exhausted,canonical_identity,checkpoint)
                select %s,%s,'comments',%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb,__PAGE_CHECKPOINT__ from progress
                returning (select checkpoint_hash from progress) as checkpoint_hash""".replace(
                    "__CHECKPOINT_UPDATE__", checkpoint_update
                ).replace("__PAGE_CHECKPOINT__", page_checkpoint_sql),
                (
                    *checkpoint_params,
                    owned["run_id"],
                    owned["target_key"],
                    str(uuid4()),
                    owned["run_id"],
                    owned["target_key"],
                    target["owner_generation"],
                    evidence_id,
                    evidence.captured_at,
                    evidence.content_hash,
                    page.parent_comment_id,
                    page.next_cursor,
                    page.exhausted,
                    stable_json(identity),
                    *page_checkpoint_params,
                ),
            )
            if cur.rowcount != 1:
                raise LostOwnership("Comment page checkpoint did not retain its receipt")
            result_hash = cur.fetchone()["checkpoint_hash"]
            if page_transaction is not None:
                page_transaction.persisted = True
            return result_hash
