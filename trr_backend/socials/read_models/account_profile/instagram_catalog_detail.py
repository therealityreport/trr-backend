"""Independent Instagram and Facebook counts for the admin catalog item."""

from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from trr_backend.socials.instagram.comment_counts import count
from trr_backend.socials.instagram.comments_scrapling.post_metrics import POST_METRICS_KEY
from trr_backend.socials.instagram.post_details import metric_hidden
from trr_backend.socials.instagram.post_normalizer import (
    _PLAY_COUNT_ALIASES,
    _REPOST_COUNT_ALIASES,
    _SHARE_COUNT_ALIASES,
)

_LIKE_FIELDS = ("like_count", "likesCount", "likes_count", "likes", "edge_liked_by", "edge_media_preview_like")
_COMMENT_FIELDS = (
    "comment_count",
    "commentsCount",
    "comments_count",
    "edge_media_to_comment",
    "edge_media_to_parent_comment",
)
_VIEW_FIELDS = (
    "video_view_count",
    "videoViewCount",
    "view_count",
    "viewCount",
    "views_count",
    "video_views_observed",
    "views",
)
_IG_PLAY_FIELDS = ("ig_play_count", "igPlayCount")
_FACEBOOK_FIELDS = {
    "comments_count": ("fb_comment_count", "fbCommentCount"),
    "likes_count": ("fb_like_count", "fbLikeCount"),
    "plays_count": ("fb_play_count", "fbPlayCount"),
}


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _first_known(*values: Any) -> int | None:
    for value in values:
        if (known := count(_mapping(value).get("count") if isinstance(value, Mapping) else value)) is not None:
            return known
    return None


def catalog_metric_observations(
    details: Mapping, raw: Mapping, row: Mapping, comment_counts: Mapping
) -> dict[str, dict]:
    """Use one dated observation for both the displayed value and its provenance."""
    merged: dict[str, dict] = {}
    times: dict[str, datetime] = {}
    sources = _mapping(comment_counts.get("observations"))
    count_metrics = {}
    for field, key in (
        ("post_reported_count", "comments_count"),
        ("facebook_count_observed_on_instagram", "fb_comment_count"),
    ):
        source = _mapping(sources.get(field))
        if source.get("status") == "observed":
            count_metrics[key] = {
                "value": source.get("value"),
                "source": source.get("source_field"),
                "observed_at": source.get("observed_at"),
            }
    for observations in (_mapping(details.get("metrics")), _mapping(raw.get(POST_METRICS_KEY)), count_metrics):
        for key, record in observations.items():
            if not isinstance(record, Mapping) or count(record.get("value")) is None:
                continue
            if any(metric_hidden(node, key) for node in (row, raw, _mapping(raw.get("node")))):
                continue
            try:
                stamp = datetime.fromisoformat(str(record.get("observed_at")).replace("Z", "+00:00"))
                if stamp.utcoffset() is None:
                    raise ValueError("Missing offset")
            except ValueError:
                stamp = datetime.min.replace(tzinfo=UTC)
            if key not in times or stamp > times[key]:
                times[key], merged[key] = stamp, dict(record)
    return merged


def catalog_detail_metrics(
    row: Mapping[str, Any],
    raw: Mapping[str, Any],
    post_details: Mapping[str, Any],
    comment_counts: Mapping[str, Any],
) -> tuple[dict[str, int | None], dict[str, int | None]]:
    detail_metrics = _mapping(post_details.get("metrics"))
    raw_nodes = (raw, _mapping(raw.get("node")))

    def raw_metric(fields: tuple[str, ...]) -> int | None:
        return _first_known(*(node.get(field) for field in fields for node in raw_nodes))

    def observed(name: str) -> int | None:
        return _first_known(_mapping(detail_metrics.get(name)).get("value"))

    # Legacy likes and comments default to zero. Only source evidence can establish a true zero.
    # Historical views can contain play counts. A distinct view field establishes a view count.
    hide_likes_and_views = any(
        node.get(field) is True
        for node in (row, *raw_nodes)
        for field in ("like_and_view_counts_disabled", "hide_like_and_view_counts")
    )
    likes = observed("likes")
    views = observed("views")
    plays = observed("video_play_count")
    ig_plays = observed("ig_play_count")
    if not hide_likes_and_views:
        likes = _first_known(likes, raw_metric(_LIKE_FIELDS), count(row.get("likes")) or None)
        plays = _first_known(plays, row.get("video_play_count"), raw_metric(_PLAY_COUNT_ALIASES))
        ig_plays = _first_known(ig_plays, row.get("ig_play_count"), raw_metric(_IG_PLAY_FIELDS))
        views = _first_known(views, raw_metric(_VIEW_FIELDS))
        if views is None and plays is None and ig_plays is None:
            views = count(row.get("views")) or None
    comments = _first_known(
        observed("comments_count"),
        comment_counts.get("post_reported_count"),
        raw_metric(_COMMENT_FIELDS),
        count(row.get("comments_count")) or None,
    )
    reposts = _first_known(
        observed("media_repost_count"), row.get("media_repost_count"), raw_metric(_REPOST_COUNT_ALIASES)
    )
    shares = observed("share_count")
    if not any(node.get("share_count_disabled") is True for node in raw_nodes):
        shares = _first_known(shares, row.get("share_count"), raw_metric(_SHARE_COUNT_ALIASES))
    saved = {
        "likes": likes,
        "comments": comments,
        "comments_count": comments,
        "views": views,
        "video_views": views,
        "video_play_count": plays,
        "ig_play_count": ig_plays,
        "reposts": reposts,
        "shares": shares,
        "retweets": None,
        "replies_count": None,
        "quotes": None,
        "saves": None,
        "engagement": None,
    }
    for key, name in (
        ("likes", "likes"),
        ("views", "views"),
        ("video_views", "views"),
        ("video_play_count", "video_play_count"),
        ("ig_play_count", "ig_play_count"),
        ("comments", "comments_count"),
        ("comments_count", "comments_count"),
        ("shares", "share_count"),
    ):
        if any(metric_hidden(node, name) for node in (row, *raw_nodes)):
            saved[key] = None
    crosspost = _mapping(raw.get("facebook_crosspost"))
    facebook = {
        response_key: _first_known(
            observed(fields[0]),
            row.get(fields[0]),
            crosspost.get(response_key),
            *(crosspost.get(field) for field in fields),
            raw_metric(fields),
        )
        for response_key, fields in _FACEBOOK_FIELDS.items()
    }
    if facebook["comments_count"] is None:
        facebook["comments_count"] = count(comment_counts.get("facebook_count_observed_on_instagram"))
    return saved, facebook
