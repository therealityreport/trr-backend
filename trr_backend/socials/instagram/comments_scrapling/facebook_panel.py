"""Extract a Facebook count observed on an anonymous Instagram post."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import urlparse

from trr_backend.socials.instagram.permalink_metadata import _iter_data_sjs_payloads


def _value(value: Any) -> int | None:
    if type(value) is int and 0 <= value <= 2_147_483_647:
        return value
    return None


def native_count(html: str, shortcode: str) -> int | None:
    observation = native_count_with_field(html, shortcode)
    return observation[0] if observation is not None else None


def native_count_with_field(html: str, shortcode: str, *, media_id: str | None = None) -> tuple[int, str] | None:
    """Accept a direct field only on a media object identifying this post."""
    from trr_backend.socials.instagram.comments_scrapling.post_metrics import _is_target

    observations: dict[str, set[int]] = {}
    stack: list[Any] = list(_iter_data_sjs_payloads(html))
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            if node.get("shortcode", node.get("code")) == shortcode and (
                media_id is None or _is_target(node, shortcode=shortcode, media_id=media_id)
            ):
                for field in ("fb_comment_count", "fbCommentCount"):
                    value = _value(node.get(field))
                    if value is not None:
                        observations.setdefault(field, set()).add(value)
            stack.extend(node.values())
        elif isinstance(node, list):
            stack.extend(node)
    values = set().union(*observations.values())
    if len(values) != 1:
        return None
    field = "fb_comment_count" if "fb_comment_count" in observations else "fbCommentCount"
    return values.pop(), field


def panel_count(html: str, shortcode: str, url: str, gated: bool) -> int | None:
    from scrapling.parser import Selector

    parsed = urlparse(url)
    if gated or parsed.hostname not in {"instagram.com", "www.instagram.com"}:
        return None
    if not re.fullmatch(rf"/(?:p|reel|tv)/{re.escape(shortcode)}/?", parsed.path):
        return None
    soup = Selector(html)
    if soup.css('form[action*="login"], input[name="password"]'):
        return None
    values = set()
    pattern = re.compile(r"This (?:reel|post) has\s+([0-9][0-9,]*)\s+comments? from Facebook\.\Z", re.I)
    for outer in soup.css("div"):
        children = outer.xpath("./div | ./span")
        if len(children) != 2:
            continue
        icon, notice = children
        if not icon.css(":scope:is(div)"):
            continue
        if not icon.css('svg circle[cx="12"][cy="12"][r="11.25"]'):
            continue
        if not any(str(path.attrib.get("d", "")).startswith("M16.671 15.469") for path in icon.css("svg path")):
            continue
        match = pattern.fullmatch(" ".join(notice.get_all_text(separator=" ", strip=True).split()))
        if match:
            raw = match.group(1)
            if re.fullmatch(r"(?:0|[1-9][0-9]*|[1-9][0-9]{0,2}(?:,[0-9]{3})+)", raw):
                value = _value(int(raw.replace(",", "")))
                if value is not None:
                    values.add(value)
    return next(iter(values)) if len(values) == 1 else None


async def inspect_panel_page(page: Any, shortcode: str) -> dict[str, Any]:
    """Read the active post only, with at most one public comment expansion."""
    return await page.evaluate(
        r"""async (shortcode) => {
            let expanded = false;
            const gated = () => !['instagram.com', 'www.instagram.com'].includes(location.hostname) ||
                !new RegExp('^/(p|reel|tv)/' + shortcode + '/?$').test(location.pathname) ||
                !!document.querySelector('form[action*="login"], input[name="password"]');
            const scopeForPost = () => {
                const dialogs = [...document.querySelectorAll('[role="dialog"]')];
                const mains = [...document.querySelectorAll('main')];
                const articles = mains.length === 1 ? [...mains[0].querySelectorAll('article')] : [];
                if (articles.length > 1) return null;
                if (dialogs.length === 1) return dialogs[0];
                if (dialogs.length === 0 && mains.length === 1) return mains[0];
                return null;
            };
            const isVisible = e => e.getClientRects().length > 0 && getComputedStyle(e).visibility === 'visible';
            const notices = scope => scope ? [...scope.querySelectorAll('div')].filter(e => {
                const children = [...e.children];
                if (children.length !== 2 || children[0].tagName !== 'DIV' ||
                    !['DIV', 'SPAN'].includes(children[1].tagName)) return false;
                if (!children[0].querySelector('svg circle[cx="12"][cy="12"][r="11.25"]')) return false;
                if (![...children[0].querySelectorAll('svg path')].some(p =>
                    (p.getAttribute('d') || '').startsWith('M16.671 15.469'))) return false;
                if (!/^This (reel|post) has\s+[\d,]+\s+comments? from Facebook\.$/i.test(
                    (children[1].innerText || '').replace(/\s+/g, ' ').trim())) return false;
                return isVisible(e) && !e.closest('aside, nav, [aria-label*="suggest" i]');
            }) : [];
            const control = scope => {
                if (!scope) return null;
                const match = /^(view (all )?(?:[0-9,]+ )?comments|comments?)$/i;
                const name = e => (e.getAttribute('aria-label') || e.innerText ||
                    e.querySelector('svg[aria-label]')?.getAttribute('aria-label') || '').trim();
                const candidates = [...scope.querySelectorAll('button, [role="button"]')].filter(e =>
                    isVisible(e) && !e.closest('aside, nav, [aria-label*="suggest" i]') &&
                    match.test(name(e)));
                return candidates.length === 1 ? candidates[0] : null;
            };
            const until = async (predicate, ms) => {
                const end = Date.now() + ms;
                while (!gated() && !predicate() && Date.now() < end)
                    await new Promise(resolve => setTimeout(resolve, 100));
            };
            await until(() => scopeForPost(), 3000);
            await until(() => notices(scopeForPost()).length || control(scopeForPost()), 3000);
            if (!gated() && !notices(scopeForPost()).length) {
                const button = control(scopeForPost());
                if (button) {
                    expanded = true;
                    button.click();
                    await until(() => notices(scopeForPost()).length, 3000);
                }
            }
            const scope = scopeForPost();
            return {url: location.href, gated: gated(), html: notices(scope).map(e => e.outerHTML).join(''),
                expanded, scoped: Boolean(scope),
                login_prompt: /log in to/i.test(document.body.innerText),
                notice_text_visible: /comments? from Facebook/i.test(scope?.innerText || '')};
        }""",
        shortcode,
    )
