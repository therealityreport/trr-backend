"""Read exact counters from the logged-out post document and creator Reels grid."""

import re
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, TypedDict

from psycopg2.extras import Json

from trr_backend.db import pg
from trr_backend.socials.instagram.comment_counts import count
from trr_backend.socials.instagram.post_normalizer import (
    _PLAY_COUNT_ALIASES,
    _REPOST_COUNT_ALIASES,
    _SHARE_COUNT_ALIASES,
)
from trr_backend.socials.instagram.public_post_extractor import _candidate_score, iter_application_json_payloads

POST_METRICS_KEY = "instagram_public_post_metrics"
_HANDLE_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.]{0,29}")
_ENGAGEMENT_FIELDS = {"media_repost_count": _REPOST_COUNT_ALIASES, "share_count": _SHARE_COUNT_ALIASES}


class PostMetricObservation(TypedDict):
    value: int
    source: str
    observed_at: str


@dataclass
class PublicPostDocument:
    comment_likes: dict[str, int] = field(default_factory=dict)
    post_metrics: dict[str, PostMetricObservation] = field(default_factory=dict)
    reel_owner: str | None = None
    post_details: dict[str, Any] | None = field(default=None, repr=False)


def _relay_data(html: str) -> Iterator[dict[str, Any]]:
    stack = iter_application_json_payloads(html)
    while stack:
        node = stack.pop()
        if isinstance(node, list):
            stack.extend(node)
        elif isinstance(node, dict):
            data = node.get("data")
            if isinstance(data, dict):
                yield data
            stack.extend(node.values())


def _relay_objects(html: str, key: str) -> Iterator[dict[str, Any]]:
    for data in _relay_data(html):
        if isinstance(media := data.get(key), dict):
            yield media


def _is_target(node: Mapping[str, Any], *, shortcode: str, media_id: str) -> bool:
    from trr_backend.socials.instagram.permalink_metadata import normalize_instagram_media_id

    codes = {node[key] for key in ("shortcode", "code", "shortCode") if isinstance(node.get(key), str)}
    ids = {normalize_instagram_media_id(node[key]) for key in ("pk", "id", "media_id") if node.get(key) is not None}
    expected = normalize_instagram_media_id(media_id)
    return codes == {shortcode} and expected is not None and ids == {expected}


def _edge_nodes(connection: Any) -> Iterator[dict[str, Any]]:
    edges = connection.get("edges") if isinstance(connection, dict) else None
    if isinstance(edges, list):
        for edge in edges:
            if isinstance(edge, dict) and isinstance(edge.get("node"), dict):
                yield edge["node"]


def _document_comment_likes(nodes: Iterator[dict[str, Any]]) -> dict[str, int]:
    observed: dict[str, set[int]] = {}
    for node in nodes:
        identity = str(node.get("pk") or "")
        likes = count(node.get("comment_like_count"))
        if identity.isascii() and identity.isdigit() and likes is not None:
            observed.setdefault(identity, set()).add(likes)
    return {identity: next(iter(values)) for identity, values in observed.items() if len(values) == 1}


def _read_engagement(media: Mapping[str, Any]) -> dict[str, PostMetricObservation]:
    observations = {}
    for name, fields in _ENGAGEMENT_FIELDS.items():
        if name == "share_count" and media.get("share_count_disabled") is True:
            continue
        for field_name in fields:
            value = count(media.get(field_name))
            if value is not None:
                observations[name] = _observation(value, f"public_post_document.{field_name}")
                break
    return observations


def _post_details_media(data: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    for key in ("fetch__XDTMediaDict", "xdt_shortcode_media"):
        if isinstance(media := data.get(key), dict):
            yield media
    web_info = data.get("xdt_api__v1__media__shortcode__web_info")
    items = web_info.get("items") if isinstance(web_info, dict) else None
    if isinstance(items, list):
        yield from (item for item in items if isinstance(item, dict))


def _target_post_details(
    relay_data: Iterable[dict[str, Any]], *, shortcode: str, media_id: str
) -> Iterator[dict[str, Any]]:
    for data in relay_data:
        for media in _post_details_media(data):
            if _is_target(media, shortcode=shortcode, media_id=media_id):
                yield media


def read_public_post_document(
    html: str, *, shortcode: str, media_id: str, include_post_details: bool = False
) -> PublicPostDocument:
    result = PublicPostDocument()
    relay_data = list(_relay_data(html))
    detail_candidates = []
    for media in (data.get("xig_polaris_media") for data in relay_data):
        if not isinstance(media, dict) or not _is_target(media, shortcode=shortcode, media_id=media_id):
            continue
        details = media.get("if_not_gated_logged_out")
        if not isinstance(details, dict):
            details = media
        elif not _is_target(details, shortcode=shortcode, media_id=media_id):
            continue
        if include_post_details:
            detail_candidates.append(details)
        result.comment_likes.update(_document_comment_likes(_edge_nodes(media.get("comments_connection"))))
        user = details.get("user")
        owner = user.get("username") if isinstance(user, dict) else None
        plays_hidden = details.get("like_and_view_counts_disabled") is True
        if (
            not plays_hidden
            and details.get("product_type") == "clips"
            and isinstance(owner, str)
            and _HANDLE_RE.fullmatch(owner)
        ):
            result.reel_owner = owner
        for name, observation in _read_engagement(details).items():
            result.post_metrics.setdefault(name, observation)
        if not plays_hidden:
            for key in _PLAY_COUNT_ALIASES:
                value = count(details.get(key))
                if value is not None:
                    result.post_metrics.setdefault(
                        "video_play_count", _observation(value, f"public_post_document.{key}")
                    )
                    break
        break
    for detail in _target_post_details(relay_data, shortcode=shortcode, media_id=media_id):
        if include_post_details:
            detail_candidates.append(detail)
        for name, observation in _read_engagement(detail).items():
            result.post_metrics.setdefault(name, observation)
    if detail_candidates:
        candidate = max(detail_candidates, key=_candidate_score)
        if _candidate_score(candidate) > 1:
            result.post_details = candidate
    return result


def read_reels_grid_plays(
    html: str,
    *,
    owner: str,
    shortcode: str,
    media_id: str,
) -> PostMetricObservation | None:
    values: set[int] = set()
    for profile in _relay_objects(html, "xig_user_by_username"):
        if profile.get("username", owner) != owner:
            continue
        for node in _edge_nodes(profile.get("polaris_clips_connection")):
            if not _is_target(node, shortcode=shortcode, media_id=media_id):
                continue
            if node.get("like_and_view_counts_disabled") is True:
                return None
            value = count(node.get("play_count"))
            if value is not None:
                values.add(value)
    if len(values) != 1:
        return None
    return _observation(values.pop(), "public_reels_grid.play_count")


def _observation(value: int, source: str) -> PostMetricObservation:
    return {"value": value, "source": source, "observed_at": datetime.now(UTC).isoformat()}


def persist_public_post_metrics(
    conn: Any,
    *,
    post_id: str,
    observations: Mapping[str, PostMetricObservation],
) -> None:
    if not observations:
        return
    # Use the same transaction as the comment write. Missing observations do
    # not replace dedicated columns or previous values in the JSON record.
    json_patch = (
        f"jsonb_set(coalesce(raw_data, '{{}}'::jsonb), '{{{POST_METRICS_KEY}}}', "
        f"coalesce(raw_data->'{POST_METRICS_KEY}', '{{}}'::jsonb) || %s::jsonb)"
    )
    with pg.db_cursor(conn=conn, label="instagram-public-post-metrics") as cur:
        current = pg.fetch_one_with_cursor(
            cur,
            f"select raw_data->'{POST_METRICS_KEY}' as observations "
            "from social.instagram_posts where id = %s for update",
            [post_id],
        )
        if current is None:
            raise ValueError("Instagram post missing during metric save")
        previous = current.get("observations") or {}
        observations = {
            key: observed
            for key, observed in observations.items()
            if observed["observed_at"] >= (previous.get(key) or {}).get("observed_at", "")
        }
        if not observations:
            return
        patch = Json(dict(observations))
        cur.execute(
            f"""
            update social.instagram_posts
            set video_play_count = coalesce(%s, video_play_count),
                media_repost_count = coalesce(%s, media_repost_count),
                raw_data = {json_patch}
            where id = %s
            """,
            [
                observations["video_play_count"]["value"] if "video_play_count" in observations else None,
                observations["media_repost_count"]["value"] if "media_repost_count" in observations else None,
                patch,
                post_id,
            ],
        )
        cur.execute(
            f"update social.instagram_post_payloads set raw_data = {json_patch}, payload_updated_at = now() "
            "where post_id = %s and raw_data is not null",
            [patch, post_id],
        )
