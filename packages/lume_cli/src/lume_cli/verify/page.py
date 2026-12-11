"""The ``page`` executor. Registered now, implemented with Playwright (T16).

Screenshots will be written to ``.verify/screens/``.
"""

from lume_cli.verify.context import Context, Outcome, skipped
from lume_cli.verify.schema import PageItem


def check(item: PageItem, context: Context) -> Outcome:
    """Skip with a warning until pages can be rendered."""
    del context
    return skipped(f"page checks arrive with T16; {item.url} not opened")
