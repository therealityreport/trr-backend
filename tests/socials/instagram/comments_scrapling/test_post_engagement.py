"""Regression coverage for Instagram's separate repost and share counters."""

import json

import pytest

from trr_backend.socials.instagram.comments_scrapling import post_metrics
from trr_backend.socials.instagram.post_normalizer import _extract_repost_count, _extract_share_count

SHORTCODE = "DgPzrqvx3HV"
MEDIA_ID = "4039674691982946773"


def _post_document(**counts):
    media = {"code": SHORTCODE, "pk": MEDIA_ID, **counts}
    related = {"code": "DifferentPost", "pk": "42", "media_repost_count": 99, "reshare_count": 99}
    payload = {
        "require": [
            {"result": {"data": {"fetch__XDTMediaDict": media}}},
            {"result": {"data": {"fetch__XDTMediaDict": related}}},
        ],
    }
    return f'<script type="application/json" data-sjs>{json.dumps(payload)}</script>'


def test_public_document_reads_reshare_count_as_shares():
    fields = {"media_repost_count": 4, "reshare_count": 10, "share_count_disabled": False}
    public = post_metrics.read_public_post_document(
        _post_document(**fields), shortcode=SHORTCODE, media_id=MEDIA_ID
    ).post_metrics

    assert _extract_repost_count(fields) == public["media_repost_count"]["value"] == 4
    assert _extract_share_count(fields) == public["share_count"]["value"] == 10
    assert public["share_count"]["source"] == "public_post_document.reshare_count"


@pytest.mark.parametrize("value,hidden,expected", [(None, False, {}), (0, False, {"share_count": 0}), (10, True, {})])
def test_missing_hidden_and_explicit_zero_public_share_count(value, hidden, expected):
    public = post_metrics.read_public_post_document(
        _post_document(reshare_count=value, share_count_disabled=hidden), shortcode=SHORTCODE, media_id=MEDIA_ID
    ).post_metrics

    assert {name: observation["value"] for name, observation in public.items()} == expected


def test_public_document_ignores_counts_from_media_with_wrong_id():
    html = _post_document(media_repost_count=4, reshare_count=10).replace(MEDIA_ID, "9")

    assert post_metrics.read_public_post_document(html, shortcode=SHORTCODE, media_id=MEDIA_ID).post_metrics == {}


def test_only_verified_native_media_is_returned_as_selected_details():
    fields = {"caption": {"text": "Post caption"}, "media_type": 1, "comment_count": 0}
    html = _post_document(**fields)

    assert post_metrics.read_public_post_document(html, shortcode=SHORTCODE, media_id=MEDIA_ID).post_details is None
    assert post_metrics.read_public_post_document(
        html, shortcode=SHORTCODE, media_id=MEDIA_ID, include_post_details=True
    ).post_details == {"code": SHORTCODE, "pk": MEDIA_ID, **fields}
    assert (
        post_metrics.read_public_post_document(
            html, shortcode=SHORTCODE, media_id="9", include_post_details=True
        ).post_details
        is None
    )
