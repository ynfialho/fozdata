"""The ``page`` executor: open a public page in Chromium and check it.

The page is served by ``web_site.portal`` over this repository's API. A check
passes when the status matches, every ``contains`` text is visible, the
``<title>`` and meta description hold their expected texts and, with
``screenshot: true``, a full-page PNG is written to ``<report dir>/screens``.
"""

from pathlib import Path

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, sync_playwright

from lume_cli.verify.context import PASSED, Context, Outcome, failed
from lume_cli.verify.schema import PageItem

TIMEOUT_MS = 30_000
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
            response = page.goto(f"{site.base_url}{item.url}", timeout=TIMEOUT_MS)
            reasons = problems(item, page, response.status if response else 0)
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
