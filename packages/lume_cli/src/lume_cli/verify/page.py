"""The ``page`` executor: open a page of the portal in Chromium and check it.

The page is served by ``web_site.portal`` over this repository's API. When the
site has credentials and the item does not set ``login: false``, the browser
first signs in through the login form. A check passes when a ``redirect_to`` URL
answers a 307 to it, the status matches, every ``contains`` text is visible, the
``<title>`` and meta description hold their expected texts and, with
``screenshot: true``, a full-page PNG is written to ``<report dir>/screens``.
An item with ``content_type`` is an asset check instead: the URL is fetched
without following redirects and the page is not rendered.
"""

from pathlib import Path
from urllib.parse import urljoin, urlsplit

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, sync_playwright

from lume_cli.verify.context import PASSED, Context, Outcome, WebSite, failed
from lume_cli.verify.schema import PageItem

TIMEOUT_MS = 30_000
LOGIN_TIMEOUT_MS = 10_000
LOGIN_PATH = "/entrar"
LOGIN_FIELDS = ("input[name=usuario]", "input[name=senha]")
SUBMIT = "button[type=submit]"
TEMPORARY_REDIRECT = 307
DESCRIPTION_SCRIPT = (
    "document.querySelector('meta[name=description]')?.getAttribute('content') ?? ''"
)


def problems(item: PageItem, page: Page, status: int) -> list[str]:
    """Return what the opened page lacks against the item's expectations."""
    expect = item.expect
    reasons: list[str] = []
    if status != expect.status:
        reasons.append(f"status {status}, expected {expect.status}")
    text = page.inner_text("body")
    reasons.extend(
        f"text {wanted!r} not on the page"
        for wanted in expect.contains
        if wanted not in text
    )
    title = page.title()
    reasons.extend(
        f"title {title!r} lacks {wanted!r}"
        for wanted in expect.title_contains
        if wanted not in title
    )
    description = str(page.evaluate(DESCRIPTION_SCRIPT))
    reasons.extend(
        f"meta description {description!r} lacks {wanted!r}"
        for wanted in expect.description_contains
        if wanted not in description
    )
    return reasons


def log_in(page: Page, site: WebSite) -> list[str]:
    """Sign in through the login form; return why it failed, if it did.

    A site without credentials is open and needs no sign-in.
    """
    if site.credentials is None:
        return []
    user, password = site.credentials
    page.goto(f"{site.base_url}{LOGIN_PATH}", timeout=TIMEOUT_MS)
    for selector, value in zip(LOGIN_FIELDS, (user, password), strict=True):
        page.fill(selector, value)
    page.click(SUBMIT)
    try:
        page.wait_for_url(
            lambda url: urlsplit(url).path != LOGIN_PATH, timeout=LOGIN_TIMEOUT_MS
        )
    except PlaywrightError:
        return [f"signing in as {user!r} did not leave {LOGIN_PATH}"]
    return []


def redirect_problems(page: Page, site: WebSite, url: str, expected: str) -> list[str]:
    """Return how the URL's first answer differs from a 307 to expected."""
    response = page.request.get(f"{site.base_url}{url}", max_redirects=0)
    location = response.headers.get("location", "")
    reasons: list[str] = []
    if response.status != TEMPORARY_REDIRECT:
        reasons.append(f"status {response.status}, expected a 307 to {expected}")
    elif urljoin(site.base_url + url, location) != f"{site.base_url}{expected}":
        reasons.append(f"redirect to {location!r}, expected {expected!r}")
    return reasons


def asset_problems(page: Page, site: WebSite, item: PageItem) -> list[str]:
    """Return how the URL's raw answer differs from the expected asset."""
    response = page.request.get(f"{site.base_url}{item.url}", max_redirects=0)
    reasons: list[str] = []
    if response.status != item.expect.status:
        reasons.append(f"status {response.status}, expected {item.expect.status}")
    wanted = item.expect.content_type or ""
    kind = response.headers.get("content-type", "")
    if not kind.startswith(wanted):
        reasons.append(f"content type {kind!r}, expected {wanted!r}")
    return reasons


def screenshot_path(item: PageItem, folder: Path) -> Path:
    """Return where the item's screenshot is written."""
    return folder / f"{item.id}.png"


def check(item: PageItem, context: Context) -> Outcome:
    """Open the item's URL and compare the page with its expectations."""
    with context.web() as site, sync_playwright() as playwright:
        try:
            browser = playwright.chromium.launch()
        except PlaywrightError as error:
            return failed(
                "Chromium is not available; run `playwright install chromium`",
                output=str(error)[:300],
            )
        try:
            page = browser.new_page(viewport={"width": 1280, "height": 800})
            if item.login:
                login_failures = log_in(page, site)
                if login_failures:
                    return failed(*login_failures)
            if item.expect.content_type is not None:
                reasons = asset_problems(page, site, item)
                return failed(*reasons) if reasons else Outcome(PASSED)
            reasons: list[str] = []
            if item.expect.redirect_to is not None:
                reasons.extend(
                    redirect_problems(page, site, item.url, item.expect.redirect_to)
                )
            response = page.goto(f"{site.base_url}{item.url}", timeout=TIMEOUT_MS)
            reasons.extend(problems(item, page, response.status if response else 0))
            if item.expect.screenshot:
                context.screens_dir.mkdir(parents=True, exist_ok=True)
                page.screenshot(
                    path=screenshot_path(item, context.screens_dir), full_page=True
                )
        finally:
            browser.close()
    if reasons:
        return failed(*reasons)
    return Outcome(PASSED)
