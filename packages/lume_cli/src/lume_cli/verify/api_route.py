"""The ``api_route`` executor. Registered now, implemented with the API (T14)."""

from lume_cli.verify.context import Context, Outcome, skipped
from lume_cli.verify.schema import ApiRouteItem


def check(item: ApiRouteItem, context: Context) -> Outcome:
    """Skip with a warning until the API exists."""
    del context
    return skipped(f"api_route checks arrive with T14; {item.request} not called")
