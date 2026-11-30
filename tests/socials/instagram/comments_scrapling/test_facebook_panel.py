import asyncio
import json

import pytest

from trr_backend.socials.instagram.comments_scrapling.facebook_panel import (
    inspect_panel_page,
    native_count,
    panel_count,
)


def notice(value):
    return (
        '<div><div><svg><circle cx="12" cy="12" r="11.25"></circle>'
        '<path d="M16.671 15.469 x"></path></svg></div>'
        f"<div>This reel has <span>{value}</span> comments from Facebook.</div></div>"
    )


def test_native_requires_matching_media_and_preserves_zero():
    payload = {"code": "abc", "fb_comment_count": 0}
    body = '<script type="application/json" data-sjs>' + json.dumps(payload) + "</script>"
    assert native_count(body, "abc") == 0
    assert native_count(body, "other") is None


def test_panel_requires_icon_exact_text_identity_and_no_gate():
    url = "https://www.instagram.com/reel/abc/"
    assert panel_count(notice("4"), "abc", url, False) == 4
    assert panel_count(notice("0"), "abc", url, False) == 0
    assert panel_count(notice("4") + notice("4"), "abc", url, False) == 4
    assert panel_count(notice("4") + notice("5"), "abc", url, False) is None
    assert panel_count(notice("4"), "other", url, False) is None
    assert panel_count(notice("4"), "abc", url, True) is None
    assert panel_count(notice("4") + '<input name="password">', "abc", url, False) is None
    assert panel_count("<div>This reel has 4 comments from Facebook.</div>", "abc", url, False) is None
    assert panel_count(notice("1").replace("reel", "post").replace("comments", "comment"), "abc", url, False) == 1


@pytest.mark.browser
def test_inspect_panel_with_real_browser_and_intercepted_post():
    from playwright.async_api import async_playwright

    async def run():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch(headless=True)
            try:
                page = await browser.new_page()
                body = (
                    "<main><button onclick=\"document.querySelector('#panel').hidden=false\">"
                    '<svg aria-label="Comment" width="20" height="20"></svg></button><div id="panel" hidden>'
                    + notice("4")
                    + "</div></main>"
                )
                await page.route("**/*", lambda route: route.fulfill(status=200, body=body, content_type="text/html"))
                await page.goto("https://www.instagram.com/p/abc/")
                state = await inspect_panel_page(page, "abc")
                assert state["gated"] is False
                assert state["expanded"] and state["notice_text_visible"]
                assert await page.locator("#panel").is_visible()
                assert panel_count(state["html"], "abc", state["url"], state["gated"]) == 4
                delayed = (
                    '<main id="post"></main><aside><button onclick="window.wrong=true">Comments</button></aside>'
                    "<script>setTimeout(() => { document.querySelector('#post').innerHTML = "
                    + json.dumps(
                        "<button onclick=\"setTimeout(() => document.querySelector('#panel').hidden=false, 200)\">"
                        'View all 7 comments</button><div id="panel" hidden>' + notice("7") + "</div>"
                    )
                    + "; }, 200)</script>"
                )
                await page.set_content(delayed)
                state = await inspect_panel_page(page, "abc")
                assert panel_count(state["html"], "abc", state["url"], state["gated"]) == 7
                assert await page.evaluate("window.wrong !== true")
                await page.set_content(
                    '<main><button onclick="window.clicked=true">Comments</button>' + notice("4") + "</main>"
                )
                state = await inspect_panel_page(page, "abc")
                assert panel_count(state["html"], "abc", state["url"], state["gated"]) == 4
                assert await page.evaluate("window.clicked !== true")
                await page.set_content("<main><article></article><article></article>" + notice("4") + "</main>")
                state = await inspect_panel_page(page, "abc")
                assert state["html"] == ""
                await page.set_content('<main><input name="password">' + notice("4") + "</main>")
                state = await inspect_panel_page(page, "abc")
                assert state["gated"] is True
            finally:
                await browser.close()

    asyncio.run(run())
