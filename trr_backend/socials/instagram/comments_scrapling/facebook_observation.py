"""Persist verified public comment count observations for an Instagram post."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any

from psycopg2.extras import Json

from trr_backend.db import pg
from trr_backend.socials.instagram import comment_counts as counts

_METRIC = "facebook_count_observed_on_instagram"


def persist_facebook_comment_observation(
    conn: Any, *, post_id: str, value: int, source_field: str, observed_at: datetime | str
) -> None:
    """Lock the post first, preserve concurrent observations and both payload read paths."""
    if source_field not in {"facebook_comments_notice", "fb_comment_count", "fbCommentCount"}:
        raise ValueError("Unknown Instagram Facebook count source")
    if counts.count(value) is None or not isinstance(value, int) or value > 2147483647:
        raise ValueError("Invalid Facebook comment count")
    timestamp = counts._time(observed_at)
    if timestamp is None or datetime.fromisoformat(timestamp.replace("Z", "+00:00")).tzinfo is None:
        raise ValueError("Facebook observation requires a timestamp with timezone")
    incoming = counts._observation(value, source_field, {}, observed_at=timestamp)
    incoming["observed_in_latest_response"] = True
    persist_public_post_count_observations(conn, post_id=post_id, observations={_METRIC: incoming})


def persist_public_post_count_observations(
    conn: Any, *, post_id: str, observations: Mapping[str, Mapping[str, Any]]
) -> None:
    """Merge approved counters without changing the owning Post Details snapshot."""
    supported = {"post_reported_count", _METRIC}
    if not observations or observations.keys() - supported:
        raise ValueError("Unsupported public post count observation")
    incoming = {key: counts._validated_observation(value, key) for key, value in observations.items()}
    for metric, item in incoming.items():
        value, timestamp = item["value"], item["observed_at"]
        if (
            value is None
            or timestamp is None
            or datetime.fromisoformat(timestamp.replace("Z", "+00:00")).tzinfo is None
        ):
            raise ValueError("Public post count observation requires a value and timestamp with timezone")
        if metric == _METRIC and value > 2147483647:
            raise ValueError("Invalid Facebook comment count")
        item["observed_in_latest_response"] = True
    with pg.db_cursor(conn=conn, label="instagram-facebook-comment-count") as cur:
        projection = counts._source_count_projection("raw_data")
        post = pg.fetch_one_with_cursor(
            cur, f"select {projection} as evidence from social.instagram_posts where id = %s for update", [post_id]
        )
        if post is None:
            raise ValueError("Instagram post missing during comment save")
        sidecar = pg.fetch_one_with_cursor(
            cur,
            f"select {projection} as evidence from social.instagram_post_payloads where post_id = %s for update",
            [post_id],
        )
        resolved = counts.reconcile_prior_observations(
            {counts.OBSERVATION_KEY: incoming},
            counts._projected_raw((sidecar or {}).get("evidence")),
            counts._projected_raw(post.get("evidence")),
        )
        selected = {key: resolved[counts.OBSERVATION_KEY][key] for key in incoming}
        # Only patch these metrics. Other observations can have different timestamps on each surface.
        patch = """jsonb_set(coalesce(raw_data, '{}'::jsonb), '{comment_count_observations}',
                     coalesce(raw_data->'comment_count_observations', '{}'::jsonb) || %s::jsonb)
                   || %s::jsonb"""
        values = [
            Json(selected),
            Json({"comment_count_observation_conflicts": resolved["comment_count_observation_conflicts"]}),
        ]
        if _METRIC in selected:
            cur.execute(
                f"update social.instagram_posts set fb_comment_count = %s, raw_data = {patch} where id = %s",
                [selected[_METRIC]["value"], *values, post_id],
            )
        else:
            cur.execute(f"update social.instagram_posts set raw_data = {patch} where id = %s", [*values, post_id])
        if sidecar:
            cur.execute(
                f"update social.instagram_post_payloads set raw_data = {patch}, payload_updated_at = now() "
                "where post_id = %s and raw_data is not null",
                [*values, post_id],
            )
