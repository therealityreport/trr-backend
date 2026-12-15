"""Source counts for a comment. Legacy integer columns still default to zero."""

from collections.abc import Mapping
from typing import Any

from .comment_counts import count

SOURCE_COUNTS = "instagram_comment_source_counts"
_COUNT_COLUMNS = {"likes": "likes", "reply_count": "reply_count", "child_comment_count": "reply_count"}


def with_comment_source_counts(raw_data: Mapping[str, Any], comment: Any) -> dict[str, Any]:
    likes = count(getattr(comment, "likes", None))
    # child_comment_count retains the native count when reply hydration changes
    # the operational reply_count for a legacy caller.
    replies = count(getattr(comment, "child_comment_count", None))
    if replies is None:
        replies = count(getattr(comment, "reply_count", None))
    return with_explicit_comment_counts(raw_data, likes=likes, reply_count=replies)


def with_explicit_comment_counts(
    raw_data: Mapping[str, Any],
    *,
    likes: int | None,
    reply_count: int | None,
) -> dict[str, Any]:
    return {
        **raw_data,
        SOURCE_COUNTS: {
            key: value for key, value in (("likes", likes), ("reply_count", reply_count)) if value is not None
        },
    }


def _observed_counts(raw_data: Any) -> Mapping[str, Any]:
    observations = raw_data.get(SOURCE_COUNTS) if isinstance(raw_data, Mapping) else None
    return observations if isinstance(observations, Mapping) else {}


def retained_comment_count(row: Mapping[str, Any], column: str) -> int | None:
    observed = count(_observed_counts(row.get("raw_data")).get(column))
    if observed is not None:
        return observed
    # A zero from a historical row had no observation marker.
    return count(row.get(column)) or None


def comment_source_count_sql(alias: str, column: str) -> str:
    observed = f"{alias}.raw_data->'{SOURCE_COUNTS}'->>'{_COUNT_COLUMNS[column]}'"
    return f"coalesce(({observed})::int, nullif({alias}.{column}, 0))"


def comment_count_conflict_values() -> dict[str, str]:
    """Keep known observations when a newer payload is sparse."""
    current = "social.instagram_comments"
    incoming_counts = f"EXCLUDED.raw_data->'{SOURCE_COUNTS}'"
    existing_counts = f"{current}.raw_data->'{SOURCE_COUNTS}'"
    values = {
        column: f"case when {incoming_counts} ? '{metric}' then EXCLUDED.{column} else {current}.{column} end"
        for column, metric in _COUNT_COLUMNS.items()
    }
    values["raw_data"] = (
        f"jsonb_set(coalesce(EXCLUDED.raw_data, '{{}}'::jsonb), '{{{SOURCE_COUNTS}}}', "
        f"coalesce({existing_counts}, '{{}}'::jsonb) || coalesce({incoming_counts}, '{{}}'::jsonb))"
    )
    # Leave legacy writers outside this observation contract compatible.
    return {
        column: f"case when EXCLUDED.raw_data ? '{SOURCE_COUNTS}' then {value} else EXCLUDED.{column} end"
        for column, value in values.items()
    }


def merge_comment_count_payloads(existing: Mapping[str, Any], incoming: dict[str, Any]) -> None:
    """Keep evidence when a comment occurs on more than one page of a batch."""
    raw_data = incoming.get("raw_data")
    if not isinstance(raw_data, dict) or SOURCE_COUNTS not in raw_data:
        return
    previous = _observed_counts(existing.get("raw_data"))
    observed = _observed_counts(raw_data)
    for column, metric in _COUNT_COLUMNS.items():
        if column in existing and metric in previous and metric not in observed:
            incoming[column] = existing[column]
    incoming["raw_data"] = {**raw_data, SOURCE_COUNTS: {**previous, **observed}}
