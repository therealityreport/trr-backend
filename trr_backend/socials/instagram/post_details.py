"""Private, per-post source details. Only values present on this media node are observations."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import asdict
from datetime import datetime
from typing import Any
from urllib.parse import urlsplit

from trr_backend.socials.instagram.asset_manifest_tracks import parse_asset_manifest_tracks
from trr_backend.socials.instagram.comment_counts import count
from trr_backend.socials.instagram.post_normalizer import (
    _PLAY_COUNT_ALIASES,
    _REPOST_COUNT_ALIASES,
    _SHARE_COUNT_ALIASES,
    _VIEW_COUNT_ALIASES,
    InstagramPost,
    child_media_nodes,
)

_METRICS = {
    "likes": ("like_count", "likesCount", "edge_liked_by", "edge_media_preview_like", "likes_count"),
    "comments_count": ("comment_count", "commentsCount", "edge_media_to_comment", "edge_media_to_parent_comment"),
    "views": (*_VIEW_COUNT_ALIASES, "clips_metadata.view_count", "video_views_observed"),
    "video_play_count": _PLAY_COUNT_ALIASES,
    "ig_play_count": ("ig_play_count", "igPlayCount"),
    "media_repost_count": _REPOST_COUNT_ALIASES,
    "share_count": _SHARE_COUNT_ALIASES,
    "fb_like_count": ("fb_like_count", "fbLikeCount", "facebook_crosspost.likes_count"),
    "fb_play_count": ("fb_play_count", "fbPlayCount", "facebook_crosspost.plays_count"),
    "fb_comment_count": ("fb_comment_count", "fbCommentCount", "facebook_crosspost.comments_count"),
}
_HIDE_ENGAGEMENT = ("like_and_view_counts_disabled", "hide_like_and_view_counts", "likeAndViewCountsDisabled")
_HIDDEN = {
    "likes": (*_HIDE_ENGAGEMENT, "like_count_hidden", "likes_hidden"),
    "views": (*_HIDE_ENGAGEMENT, "view_count_hidden", "views_hidden"),
    "video_play_count": _HIDE_ENGAGEMENT,
    "ig_play_count": _HIDE_ENGAGEMENT,
    "comments_count": ("comment_count_hidden", "comments_count_hidden"),
    "share_count": ("share_count_disabled",),
}
_SOURCE_FLAGS = ("user.is_unpublished", "commenting_disabled_for_viewer", "if_is_crawler")
_SENSITIVE = re.compile(r"password|cookie|(?:^|_)token(?:_|$)|signature|credential|sessionid|authorization", re.I)
_MISSING = object()
_REVIEWED_DETAIL_FIELDS = {
    "display_uri",
    "user.profile_image_uri",
    "image_versions2.additional_candidates",
    "is_dash_eligible",
    "number_of_qualities",
    "seo_canonical_url",
    "seo_original_audio",
}


def _get(node: Mapping, path: str) -> Any:
    value = node
    for key in path.split("."):
        if not isinstance(value, Mapping) or key not in value:
            return _MISSING
        value = value[key]
    return value


def metric_hidden(node: Mapping, metric: str) -> bool:
    return any(str(node.get(key)).lower() in {"true", "1", "yes", "on"} for key in _HIDDEN.get(metric, ()))


def metric_observations(node: Mapping, *, observed_at: datetime | str) -> dict[str, dict]:
    metrics = {}
    stamp = observed_at.isoformat() if isinstance(observed_at, datetime) else observed_at
    for metric, keys in _METRICS.items():
        if metric_hidden(node, metric):
            continue
        for key in keys:
            value = _get(node, key)
            if isinstance(value, Mapping):
                value = value.get("count")
                key += ".count"
            if isinstance(value, str) and re.fullmatch(r"[0-9]{1,3}(?:,[0-9]{3})+", value.strip()):
                value = value.strip().replace(",", "")
            number = count(value)
            if number is not None:
                metrics[metric] = {"value": number, "source": key, "observed_at": stamp}
                break
    return metrics


def _group(node: Mapping, *paths: str) -> dict:
    return {path: value for path in paths if (value := _get(node, path)) is not _MISSING}


def _known(data: dict) -> dict:
    return {key: value for key, value in data.items() if value is not None and value != [] and value != {}}


_GROUPS = {
    "topics": ("related_topic_pills", "topics", "context_items", "contextItems", "media_notes"),
    "labels": ("ai_label_info", "ai_labels", "is_ai_generated", "isPinned", "is_pinned", "accessibility_caption"),
    "sponsorship": (
        "paidPartnership",
        "is_paid_partnership",
        "affiliate",
        "sponsors",
        "sponsor_tags",
        "is_advertisement",
        "branded_content_tag_info",
    ),
    "source": (
        "id",
        "pk",
        "code",
        "shortCode",
        "shortcode",
        "url",
        "inputUrl",
        "redirectedFromUrl",
        "searchTerm",
        "searchSource",
        "facebookPage",
        "threadsNetProfile",
        "seo_canonical_url",
        "metaData",
        "error",
        "errorDescription",
        "requestErrorMessages",
        "timestamp",
        "taken_at",
        "taken_at_timestamp",
        "productType",
        "product_type",
        "isCommentsDisabled",
        "comments_disabled",
        "like_and_view_counts_disabled",
    ),
    "music": (
        "musicInfo",
        "music_info",
        "clips_metadata.music_info",
        "clips_metadata.original_sound_info",
        "clips_metadata.original_audio_info",
        "audioUrl",
        "audio_url",
        "has_audio",
        "seo_original_audio",
    ),
    "media": (
        "display_uri",
        "image_versions2.additional_candidates",
        "is_dash_eligible",
        "number_of_qualities",
        "originalWidth",
        "originalHeight",
        "original_width",
        "original_height",
        "dimensionsWidth",
        "dimensionsHeight",
        "video_duration",
        "videoDuration",
        "video_dash_manifest",
        "video_subtitles_uri",
        "transcript",
        "downloadedVideo",
    ),
}

# These fields have a maintained parser or are TRR provenance envelopes.
_PARSED_FIELDS = set(
    """
id pk code shortCode shortcode caption caption_text caption_id caption_is_edited caption_has_translation
captionId captionIsEdited captionCreatedAt caption_created_at captionHasTranslation
edge_media_to_caption hashtags mentions user owner ownerUsername ownerId ownerFullName ownerIsVerified
ownerProfilePicUrl ownerProfilePicUrlHd taggedUsers usertags edge_media_to_tagged_user coauthor_producers
coauthorProducers collaborators location locationName locationId locationSlug alt accessibilityCaption type
__typename media_type width height dimensions displayUrl display_url thumbnail_src thumbnailUrl thumbnail_url
videoUrl video_url images image_versions2 video_versions display_resources displayResourceUrls edge_sidecar_to_children
childPosts carousel_media firstComment first_comment latestComments latest_comments edge_media_preview_comment
edge_media_to_preview_comment clips_metadata audio_url video_dash_manifest mpd_url video_dash_manifest_url
dash_manifest_url video_subtitles_uri subtitles captions public_post_extractor detail_snapshot facebook_crosspost
comment_count_observations comment_count_observation_conflicts image video is_video view_metrics
""".split()
)
_PARSED_FIELDS.update(path.split(".")[0] for paths in (*_METRICS.values(), *_GROUPS.values()) for path in paths)
_PARSED_FIELDS.update(path.split(".")[0] for path in _SOURCE_FLAGS)
_PARSED_FIELDS.update(key for fields in _HIDDEN.values() for key in fields)


def _example(value: Any, key: str) -> Any:
    if _SENSITIVE.search(key):
        return "[redacted]"
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, Mapping):
        return {
            "keys": sorted(
                field
                for field in value
                if isinstance(field, str)
                and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,79}", field)
                and not _SENSITIVE.search(field)
            )[:12]
        }
    if isinstance(value, list):
        return {"items": len(value), "example_type": type(value[0]).__name__ if value else None}
    # Free text and signed links can include personal data or delivery credentials.
    if isinstance(value, str) and value.startswith(("https://", "http://")):
        try:
            return {"url_host": urlsplit(value).hostname}
        except ValueError:
            return {"type": "invalid_url"}
    return {"type": "text", "length": len(str(value))}


def unknown_fields(node: Mapping, source: str) -> dict:
    """Return only data shapes and plain numeric/boolean examples for unreviewed fields."""
    from trr_backend.ingestion.evidence import CONTENT_KEYS

    review = {}

    def record(name: str, value: Any) -> None:
        if len(review) < 128 and not _SENSITIVE.search(name):
            review[name] = {"source": source, "example": _example(value, name), "meaning": "Unconfirmed"}

    for key, value in node.items():
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,79}", key):
            continue
        if key not in _PARSED_FIELDS and key != "source_field_review":
            record(key, value)
        if key in {"user", "owner", "image_versions2", "caption", "location", "musicInfo"} and isinstance(
            value, Mapping
        ):
            for child, item in value.items():
                if isinstance(child, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,79}", child):
                    path = f"{key}.{child}"
                    if child not in CONTENT_KEYS and path not in _SOURCE_FLAGS and path not in _REVIEWED_DETAIL_FIELDS:
                        record(path, item)
    return review


def _asset_links(node: Mapping[str, Any], post: InstagramPost) -> list[dict]:
    assets = []
    seen = set()

    def add(role: str, url: Any, source: str, slide_index: int | None, **info) -> None:
        if not isinstance(url, str) or not url.startswith(("https://", "http://")):
            return
        identity = (role, slide_index, url, info.get("language"), info.get("variant_id"))
        if identity not in seen:
            assets.append(_known(dict(role=role, url=url, source=source, slide_index=slide_index, **info)))
            seen.add(identity)

    scopes = [(post.media_variants, post.media_type, None)] + [
        (child.media_variants, child.media_type, child.slide_index) for child in post.child_posts
    ]
    for variants, media_type, index in scopes:
        for item in variants:
            role = "cover" if item.media_type == "image" and media_type in {"reel", "video"} else item.media_type
            add(role, item.url, item.source, index, width=item.width, height=item.height)
    for index, scope in [(None, node), *child_media_nodes(node)]:
        for role, paths in {
            "audio": (
                "audioUrl",
                "audio_url",
                "clips_metadata.original_sound_info.progressive_download_url",
                "clips_metadata.music_info.music_asset_info.progressive_download_url",
            ),
            "subtitle": ("video_subtitles_uri", "subtitle_url", "captions_url"),
            "manifest": (
                "mpd_url",
                "video_dash_manifest_url",
                "dash_manifest_url",
                "manifest_url",
                "clips_metadata.original_sound_info.dash_manifest_url",
            ),
        }.items():
            for path in paths:
                add(role, _get(scope, path), path, index)
        for field in ("subtitles", "captions"):
            tracks = scope.get(field)
            if isinstance(tracks, list):
                for track in tracks:
                    if isinstance(track, Mapping):
                        add(
                            "subtitle",
                            track.get("url") or track.get("src"),
                            field,
                            index,
                            language=track.get("language") or track.get("srclang"),
                        )
        for track in parse_asset_manifest_tracks(scope.get("video_dash_manifest") or ""):
            info = {key: track[key] for key in ("language", "variant_id", "mime_type") if key in track}
            add(track["role"], track["url"], "video_dash_manifest", index, **info)
    return assets


def build_post_details(post: InstagramPost, *, observed_at: datetime | str) -> dict:
    node = post.raw_data
    details: dict[str, Any] = {name: _group(node, *paths) for name, paths in _GROUPS.items()}
    details["caption"] = _known({key: value for key, value in asdict(post.caption).items() if key != "raw"})
    details["people"] = _known(
        {
            "owner": _known(post.owner.to_dict()) if post.owner else None,
            "coauthors": [_known(person.to_dict()) for person in post.collaborators],
            "tagged": [person.to_dict() for person in post.tagged_users],
            "mentions": post.mentions,
            "hashtags": post.hashtags,
        }
    )
    details["people"].update(_group(node, "user.profile_image_uri"))
    details["location"] = {
        **_group(node, "locationName", "locationId", "location"),
        **(_known(asdict(post.location)) if post.location else {}),
    }
    details["media"].update(
        _known(
            {
                "type": post.media_type,
                "width": post.width,
                "height": post.height,
                "alt": post.alt_text,
                "duration": post.video_duration,
                "children": [asdict(child) for child in post.child_posts],
            }
        )
    )
    child_manifests = [
        {"slide_index": index, "text": child["video_dash_manifest"]}
        for index, child in child_media_nodes(node)
        if isinstance(child.get("video_dash_manifest"), str) and 0 < len(child["video_dash_manifest"]) <= 262144
    ]
    if child_manifests:
        details["media"]["child_manifests"] = child_manifests
    details["assets"] = _asset_links(node, post)
    details["metrics"] = metric_observations(node, observed_at=observed_at)
    details["source_flags"] = _group(node, *_SOURCE_FLAGS)
    details["previews"] = _known(
        {
            "first_comment": node.get("firstComment") or node.get("first_comment"),
            "comments": [
                {key: value for key, value in sample.to_dict().items() if key != "raw_data"}
                for sample in post.inline_comment_samples
            ],
        }
    )
    reviewed = node.get("source_field_review")
    details["unknowns"] = {
        **(reviewed if isinstance(reviewed, Mapping) else {}),
        **unknown_fields(node, post.source_shape),
    }
    return _known(details)


def public_post_source(node: Any) -> Any:
    """Keep private source observations in the service-only sidecar and retained evidence."""
    if isinstance(node, list):
        return [public_post_source(value) for value in node]
    if isinstance(node, Mapping):
        return {
            key: public_post_source(value)
            for key, value in node.items()
            if key not in _REVIEWED_DETAIL_FIELDS
            and key
            not in {
                "is_unpublished",
                "commenting_disabled_for_viewer",
                "if_is_crawler",
                "source_field_review",
                "video_dash_manifest",
                "profile_image_uri",
                "additional_candidates",
                "file_metadata",
                "post_details",
            }
        }
    return node


def merge_post_details(previous: Mapping, incoming: Mapping) -> dict:
    """Merge sparse responses without changing the capture time of absent metrics."""
    result = dict(previous)
    if "observed_at" in previous and "observed_at" in incoming and "value" in previous and "value" in incoming:
        before = datetime.fromisoformat(str(previous["observed_at"]).replace("Z", "+00:00"))
        after = datetime.fromisoformat(str(incoming["observed_at"]).replace("Z", "+00:00"))
        return dict(incoming if after >= before else previous)
    for key, value in incoming.items():
        if key in _REVIEWED_DETAIL_FIELDS:
            result[key] = value
        elif key == "source_flags" and isinstance(value, Mapping):
            result[key] = {**(result.get(key) or {}), **value}
        elif isinstance(value, Mapping) and isinstance(result.get(key), Mapping):
            result[key] = merge_post_details(result[key], value)
        elif value is not None or key not in result:
            result[key] = value
    if result.get("unknowns") and any(group in incoming for group in ("media", "music", "source", "people")):
        supplied = {key for group in ("media", "music", "source", "people") for key in incoming.get(group, {})}
        result["unknowns"] = {
            key: row
            for key, row in result["unknowns"].items()
            if key not in _REVIEWED_DETAIL_FIELDS or key not in supplied
        }
        if not result["unknowns"]:
            result.pop("unknowns")
    return result
