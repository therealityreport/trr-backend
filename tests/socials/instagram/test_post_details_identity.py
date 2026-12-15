from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from trr_backend.ingestion import public_http
from trr_backend.socials.instagram.permalink_metadata import fetch_guest_permalink_media_item, permalink_media_matches
from trr_backend.socials.instagram.request_client import InstagramRequestFailure

SHORTCODE = "DXKD0wtAHRz"
MEDIA_ID = "3875927249152668787"


def _document(payload: dict) -> str:
    return f'<html><script type="application/json">{json.dumps(payload)}</script></html>'


def _mock_guest(monkeypatch: pytest.MonkeyPatch, response: SimpleNamespace) -> list[str]:
    urls: list[str] = []

    class Session:
        discard_cookies = False

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return None

        def get(self, url, *, headers, cookies, allow_redirects, **_kwargs):
            urls.append(url)
            assert self.discard_cookies is True
            assert cookies == {}
            assert not allow_redirects
            assert not {key.lower() for key in headers} & {"cookie", "authorization"}
            return response

    monkeypatch.setattr(public_http, "PublicDocumentSession", Session)
    return urls


def test_guest_permalink_selects_matching_root_after_decoys(monkeypatch: pytest.MonkeyPatch) -> None:
    matched = {"code": SHORTCODE, "id": f"{MEDIA_ID}_2554414"}
    payload = {
        "__bbox": {
            "result": {
                "data": {
                    "fetch__XDTMediaDict": {"code": "DECOY1", "pk": MEDIA_ID},
                    "xdt_api__v1__media__shortcode__web_info": {"items": [{"code": SHORTCODE, "pk": "2345"}, matched]},
                }
            }
        }
    }
    urls = _mock_guest(monkeypatch, SimpleNamespace(status_code=200, headers={}, text=_document(payload)))

    result = fetch_guest_permalink_media_item(
        f"https://www.instagram.com/reels/{SHORTCODE}/", expected_media_id=f"{MEDIA_ID}_2554414"
    )

    assert result == matched
    assert urls == [f"https://www.instagram.com/reels/{SHORTCODE}/"]


@pytest.mark.parametrize(
    "payload",
    [
        {"data": {"xdt_api__v1__feed__user_timeline_graphql_connection": {"edges": [{"node": {"code": SHORTCODE}}]}}},
        {"data": {"fetch__XDTMediaDict": {"code": SHORTCODE, "id": "9450_2554414"}}},
        {"data": {"xdt_api__v1__media__shortcode__web_info": {"items": [{"code": "DECOY1", "id": MEDIA_ID}]}}},
        {"data": {"fetch__XDTMediaDict": {"code": SHORTCODE, "id": MEDIA_ID, "pk": "9450"}}},
        {
            "data": {
                "xig_polaris_media": {
                    "code": SHORTCODE,
                    "id": MEDIA_ID,
                    "if_not_gated_logged_out": {"code": "DECOY1", "id": MEDIA_ID},
                }
            }
        },
        {"friendlyName": "IGDBadgeCountOffMsysQuery", "data": {"fetch__XDTMediaDict": {"code": SHORTCODE}}},
    ],
)
def test_guest_permalink_rejects_listing_and_wrong_identities(monkeypatch: pytest.MonkeyPatch, payload: dict) -> None:
    _mock_guest(monkeypatch, SimpleNamespace(status_code=200, headers={}, text=_document(payload)))

    assert fetch_guest_permalink_media_item(SHORTCODE, expected_media_id=MEDIA_ID) is None


def test_guest_permalink_resolves_logged_out_polaris_media(monkeypatch):
    details = {"code": SHORTCODE, "pk": MEDIA_ID, "like_count": 0}
    matching = {"pk": MEDIA_ID, "code": SHORTCODE, "if_not_gated_logged_out": details}
    _mock_guest(
        monkeypatch,
        SimpleNamespace(status_code=200, headers={}, text=_document({"data": {"xig_polaris_media": matching}})),
    )
    assert fetch_guest_permalink_media_item(SHORTCODE, expected_media_id=MEDIA_ID) == details


@pytest.mark.parametrize(
    "status, headers, body, error_code",
    [
        (302, {"location": "/accounts/login/"}, "", "redirect_login"),
        (403, {}, "<html></html>", "forbidden"),
        (200, {}, "<html><title>Login • Instagram</title></html>", "login_required"),
    ],
)
def test_guest_permalink_ends_on_login_or_block(
    monkeypatch: pytest.MonkeyPatch, status: int, headers: dict, body: str, error_code: str
) -> None:
    urls = _mock_guest(monkeypatch, SimpleNamespace(status_code=status, headers=headers, text=body))

    with pytest.raises(InstagramRequestFailure) as exc:
        fetch_guest_permalink_media_item(SHORTCODE)

    assert exc.value.error_code == error_code
    assert urls == [f"https://www.instagram.com/p/{SHORTCODE}/"]


def test_numeric_identity_can_prove_shortcode_when_the_code_is_absent() -> None:
    assert permalink_media_matches({"pk": MEDIA_ID}, SHORTCODE, expected_media_id=MEDIA_ID)
    assert not permalink_media_matches({"pk": "445566"}, SHORTCODE, expected_media_id="445566")
