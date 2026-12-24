"""Which store serves a sync request: the recent feed or the full one.

A dataset the registry prunes (``hot_window``, or ``pruned_with`` a parent that
has one) is read through one of two feeds, never merged:

- **recent** reads Postgres only: the hot window, plus the corrections and
  tombstones publish writes back. It never opens the lake or its watermark, so
  it works while the lake is down.
- **full** reads the latest version of every key, tombstones included, from the
  history store, up to a watermark. It needs a plan with ``history``.

A request asks for the full feed with ``history=true``, with a cursor of that
feed, or with a filter on the window column whose lower bound (or a lone upper
bound) is before the window start. A plan without history gets a 403 for all
three. Every other request is served by the recent feed and told, in
``coverage.partial``, whether older rows may be missing. A cursor belongs to one
feed. When the window start moves past the filter of a recent cursor, at the turn
of a month, the cursor stays on the recent feed for a plan with history, so its
running sync does not break. Without history the same request gets the 403 above:
the client moves its lower bound to the new window start and keeps its cursor.

The watermark is ``complete_through`` of ``_foz_history_state``, written by
``foz history --backfill``: a key whose newest version is at or below it has that
version in history. It is read before the history files are listed, and the page
holds the newest version of each key at or below it. A newer version, exported or
not, comes once the watermark has passed it, so a cursor never passes a row that
is still to come. A page that reaches the end moves the cursor past every row of the
watermark, and until the watermark advances the next request is answered without
opening the lake.

Without a watermark Postgres is still whole when no publish has run for the
dataset, and serves the full feed itself. After a publish it may lack rows that
were already outside the window, so the request gets a 503.

An NDJSON page of the history store is held in memory until the client has read
it. :class:`HeldPages` caps how many are held in each process, and by each
account, apart from the Postgres stream slots, so slow history clients do not
block recent streams. A page answered without the lake is empty and takes no
place.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, time, tzinfo
from http import HTTPStatus
from typing import Any, Literal

from foz_common.logging import get_logger
from foz_datasets.registry import DatasetSpec

from foz_api.core.cold import ColdReader, unavailable
from foz_api.core.errors import ApiError, Problem
from foz_api.core.query import (
    Condition,
    Cursor,
    DatasetAccess,
    SyncWindow,
    encode_cursor,
    invalid,
    position_of,
    record_dict,
    sync_query,
)

HISTORY_STATE = "gold._foz_history_state"
BATCH_LOG = "gold._foz_publish_batches"
MAX_FULL_LIMIT = 10_000
MAX_HELD_PAGES = 4
MAX_HELD_PER_ACCOUNT = 2
HELD_IDLE_SECONDS = 60.0
MAX_ROW_ID = 2**63 - 1
NOT_READY_RETRY_SECONDS = 3600
_EXISTS = "SELECT to_regclass($1) IS NOT NULL"
_WATERMARK = "SELECT complete_through FROM gold._foz_history_state WHERE dataset = $1"
_PUBLISHED = (
    "SELECT EXISTS (SELECT 1 FROM gold._foz_publish_batches WHERE dataset = $1)"
)

Scope = Literal["recent", "full"]

logger = get_logger(__name__)


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


@dataclass(frozen=True)
class Coverage:
    """What part of a dataset a page comes from."""

    scope: Scope
    partial: bool
    window_column: str | None = None
    window_start: date | None = None
    through: datetime | None = None

    def document(self) -> dict[str, Any]:
        """Return the ``coverage`` object of a response."""
        window = None
        if self.window_column is not None:
            window = {"column": self.window_column, "start": self.window_start}
        return {
            "scope": self.scope,
            "partial": self.partial,
            "window": window,
            "through": self.through,
        }


def as_utc(moment: datetime | None) -> datetime | None:
    """Return ``updated_since`` as asked, reading a time without a zone as UTC."""
    if moment is None or moment.tzinfo is not None:
        return moment
    return moment.replace(tzinfo=UTC)


@dataclass(frozen=True)
class SyncRequest:
    """What a client asked of a dataset's sync feed, before its page size."""

    spec: DatasetSpec
    conditions: Sequence[Condition] = ()
    cursor: Cursor | None = None
    updated_since: datetime | None = None
    history: bool = False


@dataclass(frozen=True)
class Route:
    """Where a request is served from: the full feed or not, and its coverage.

    ``coverage.through`` is set once :meth:`SyncFeeds.resolve` found that the
    history store serves the request.
    """

    request: SyncRequest
    full: bool
    coverage: Coverage

    @property
    def cold(self) -> bool:
        """Return whether the history store serves the request."""
        return self.coverage.through is not None


@dataclass(frozen=True)
class SyncPage:
    """One page: its rows and the position the next page starts from."""

    rows: list[dict[str, Any]]
    position: Cursor | None


def sync_document(route: Route, found: SyncPage, size: int) -> dict[str, Any]:
    """Return the JSON document of a page of ``size`` rows asked of ``route``."""
    position = found.position
    return {
        "data": found.rows,
        "next_cursor": encode_cursor(position) if position else None,
        "has_more": len(found.rows) >= size,
        "coverage": route.coverage.document(),
    }


@dataclass
class HeldPages:
    """Counts the history pages in memory while they are read and sent.

    ``idle_seconds`` is how long a page may wait for its client to read a chunk.
    """

    maximum: int = MAX_HELD_PAGES
    per_account: int = MAX_HELD_PER_ACCOUNT
    idle_seconds: float = HELD_IDLE_SECONDS
    _held: dict[object, int] = field(default_factory=dict[object, int], init=False)

    def take(self, account_id: int, retry_after: int) -> "HeldPlace":
        """Take a place for a page of an account.

        Raises a 503 ``streams-busy`` when the account has all of its places or
        every place is taken.
        """
        if list(self._held.values()).count(account_id) >= self.per_account:
            detail = (
                f"This account is already downloading {self.per_account} history "
                "pages, its limit; finish one, then retry."
            )
            raise unavailable("streams-busy", detail, retry_after)
        if len(self._held) >= self.maximum:
            detail = "Too many history pages are being sent; retry shortly."
            raise unavailable("streams-busy", detail, retry_after)
        place = object()
        self._held[place] = account_id
        return HeldPlace(self.idle_seconds, lambda: self._held.pop(place, None))


@dataclass(frozen=True)
class HeldPlace:
    """One place of :class:`HeldPages`; ``release`` is safe to call again."""

    idle_seconds: float
    release: Callable[[], object]


def is_pruned(spec: DatasetSpec) -> bool:
    """Return whether old rows of a dataset leave Postgres."""
    return spec.hot_window is not None or spec.pruned_with is not None


def _before(value: object, start: date) -> bool:
    if isinstance(value, datetime):
        moment = value if value.tzinfo else value.replace(tzinfo=UTC)
        return moment < datetime.combine(start, time.min, UTC)
    return isinstance(value, date) and value < start


def window_bound(
    spec: DatasetSpec, conditions: Sequence[Condition], start: date | None
) -> Literal["before", "inside"] | None:
    """Return where the filters on the window column begin, None if open below.

    A row must pass every filter, so one lower bound inside the window is enough
    for ``inside``. An upper bound alone counts only when it is before the window.
    """
    if spec.hot_window is None or start is None:
        return None
    column = spec.hot_window.column
    own = [condition for condition in conditions if condition.column == column]
    lower = [_before(c.value, start) for c in own if c.operator != "<="]
    if lower:
        return "before" if all(lower) else "inside"
    return "before" if any(_before(c.value, start) for c in own) else None


@dataclass
class SyncFeeds:
    """Routes sync requests and reads their pages; see the module docstring.

    An account runs one history query at a time in each process, so one client
    cannot hold every slot of the cold reader.
    """

    access: DatasetAccess
    cold: ColdReader
    zone: tzinfo
    upgrade_url: str = "/pricing"
    clock: Callable[[], datetime] = utc_now
    held: HeldPages = field(default_factory=HeldPages)
    _reading: set[int] = field(default_factory=set[int], init=False)

    def route(self, request: SyncRequest, *, history: bool) -> Route:
        """Return the feed of a request for a plan with or without ``history``.

        Raises a 403 when the plan does not reach what was asked, and a 400 when
        ``history=true`` comes with a cursor of the recent feed.
        """
        spec = request.spec
        if not is_pruned(spec):
            return Route(request, full=False, coverage=Coverage("full", partial=False))
        window = spec.hot_window
        start = None if window is None else window.window_start(self.clock(), self.zone)
        column = None if window is None else window.column
        bound = window_bound(spec, request.conditions, start)
        cursor = request.cursor
        resumed = cursor is not None and cursor.full
        if not history and (request.history or resumed or bound == "before"):
            raise self._history_required(request, column, start)
        if request.history and cursor is not None and not cursor.full:
            detail = (
                "The cursor was issued without history=true and may have passed "
                "older rows; start the full sync without a cursor."
            )
            raise invalid(detail, "invalid-cursor")
        if resumed or request.history or (bound == "before" and cursor is None):
            coverage = Coverage("full", False, column, start)
            return Route(request, full=True, coverage=coverage)
        coverage = Coverage("recent", bound != "inside", column, start)
        return Route(request, full=False, coverage=coverage)

    def _history_required(
        self, request: SyncRequest, column: str | None, start: date | None
    ) -> ApiError:
        spec = request.spec
        if column is None or start is None:
            detail = (
                f"Your plan reads only the recent rows of {spec.name}. Send the "
                "request without history=true and without a cursor of the full "
                "sync, or upgrade."
            )
        else:
            detail = (
                f"Your plan reads {spec.name} from {start.isoformat()} on "
                f"({column}). Ask only for rows from that date or later, without "
                "history=true and without a cursor of the full sync, or upgrade."
            )
        if request.cursor is not None and not request.cursor.full:
            detail += " Your cursor is still valid: send it with the changed request."
        extensions = {
            "dataset": spec.name,
            "window_column": column,
            "window_start": None if start is None else start.isoformat(),
            "upgrade_url": self.upgrade_url,
        }
        status = HTTPStatus.FORBIDDEN
        return ApiError(
            Problem(status, "history-required", detail, extensions=extensions)
        )

    async def resolve(self, route: Route) -> Route:
        """Return the route with its watermark, if the history store serves it.

        Raises a 503 when the full feed is wanted and neither store has it whole.
        """
        if not route.full:
            return route
        through = await self._watermark(route.request.spec)
        return replace(route, coverage=replace(route.coverage, through=through))

    async def _watermark(self, spec: DatasetSpec) -> datetime | None:
        pool = self.access.pool
        has_state = await pool.fetchval(_EXISTS, HISTORY_STATE)
        if has_state:
            through: datetime | None = await pool.fetchval(_WATERMARK, spec.name)
            if through is not None:
                return through
        has_log = await pool.fetchval(_EXISTS, BATCH_LOG)
        if has_log and await pool.fetchval(_PUBLISHED, spec.name):
            logger.warning("history of %s has no watermark yet", spec.name)
            detail = (
                f"The history of {spec.name} is not complete yet; retry after the "
                "next daily update."
            )
            raise unavailable("history-not-ready", detail, NOT_READY_RETRY_SECONDS)
        return None

    def window(self, route: Route, limit: int) -> SyncWindow:
        """Return the window of a page of ``limit`` rows over Postgres."""
        request = route.request
        lag = self.access.sync_lag_seconds
        return SyncWindow(limit, lag, request.cursor, request.updated_since)

    async def page(self, route: Route, limit: int, account_id: int) -> SyncPage:
        """Return a page of a resolved route, held in memory."""
        window = self.window(route, limit)
        spec, conditions = route.request.spec, route.request.conditions
        through = route.coverage.through
        if through is not None:
            ends = replace(window, through=through)
            return await self._cold_page(route, ends, through, account_id)
        query = sync_query(spec, window, conditions)
        found = await self.access.pool.fetch(query.sql, *query.args)
        rows = [record_dict(spec, record, sync=True) for record in found]
        last = replace(position_of(found[-1]), full=route.full) if found else None
        return SyncPage(rows, last or window.cursor)

    def reads_lake(self, route: Route) -> bool:
        """Return whether a page of a resolved route opens the history store.

        It does not when Postgres serves the route, or when the request starts
        past the watermark, where the page is empty.
        """
        through = route.coverage.through
        if through is None:
            return False
        cursor, since = route.request.cursor, route.request.updated_since
        if cursor is not None and (cursor.updated_at, cursor.row_id) >= (
            through,
            MAX_ROW_ID,
        ):
            return False
        return since is None or since <= through

    async def _cold_page(
        self, route: Route, window: SyncWindow, through: datetime, account_id: int
    ) -> SyncPage:
        if not self.reads_lake(route):
            return SyncPage([], window.cursor)
        if account_id in self._reading:
            detail = "This account already has a history query running; retry shortly."
            retry_after = self.cold.limits.retry_after_seconds
            raise unavailable("history-busy", detail, retry_after)
        self._reading.add(account_id)
        try:
            page = await self.cold.sync_page(
                route.request.spec,
                window,
                route.request.conditions,
                include_deleted=True,
            )
        finally:
            self._reading.discard(account_id)
        if len(page.rows) < window.limit or page.position is None:
            return SyncPage(page.rows, Cursor(through, MAX_ROW_ID, full=True))
        return SyncPage(page.rows, replace(page.position, full=True))
