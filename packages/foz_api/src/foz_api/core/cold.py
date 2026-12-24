"""Dataset queries over the history store, for rows outside the hot window.

:class:`ColdReader` answers the queries of :mod:`foz_api.core.query` from
``history/<dataset>/`` with DuckDB: the same filters, order and cursor, over
the latest version of every key instead of the Postgres gold table.

The latest version of a key is picked before any filter runs, because an older
version can match a filter the latest one no longer does. Files are named by
the month their batch was published, so the hot window column says nothing
about which files to open, and neither does a filter on any other column that
changes between versions. The one file filter applied is on ``updated_at``: a
sync page that starts at a moment skips the batch months that ended before it.
Those files only hold versions older than the page, and a key whose latest
version is that old is not on the page.

Every query therefore ranks all versions in the files it opens, whatever its
filters and limit: the cost grows with the dataset's history, and only
``updated_since`` or a cursor lowers it. A lookup has neither. An equality
filter on a primary key column lets DuckDB rank fewer versions, but the files
are still opened.

Soft-deleted rows are hidden unless a sync page asks for them.

DuckDB runs in worker threads, over one connection whose memory limit all
requests share, and at most ``max_concurrent`` at a time. A request that finds
no slot within ``slot_wait_seconds`` is told to retry; one that does gets the
whole ``timeout_seconds`` for its query, so it is answered within the sum of
the two (25 seconds by default). A query past its time limit, or whose caller
went away, is interrupted, and its slot stays taken until its thread stops. An
interrupt cannot reach a thread waiting for the bucket, so the lake client and
DuckDB get network timeouts that end the wait within about one more time limit.
A connection that hits a fatal DuckDB error is replaced on the next request.

Values the client sent are cast to the column types before the main query, so
one that does not fit is a 422, and an error of the main query is the store's.

Text ranges and text order use DuckDB's ``en_US`` collation, which is not the
one Postgres uses. Both agree on plain letters and digits; for values with
spaces, punctuation or accents, a text range can select other rows and a text
order can differ from the hot path. Equality filters and the
``(updated_at, row_id)`` order are not affected.

History holds what ``foz publish`` changed. Rows that reached Postgres another
way are missing here until ``foz history --backfill`` has run for the dataset,
and a backfilled row keeps its old ``updated_at``, which a cursor may have
passed. A sync over this reader is complete only up to the watermark that run
records, which :mod:`foz_api.core.routing` passes as ``SyncWindow.through``. The
page then reads history as it was at that moment: versions above it are ignored
before the latest version of a key is picked, so a key with a newer version is
returned at its version before, and the newer one comes once the watermark has
passed it. The sync lag does not apply to such a page.

A published batch is not visible here until ``foz history`` has exported it.
Until then this reader answers with the version before, so a changed row looks
old and a row deleted by that batch still looks alive.
"""

import asyncio
import contextlib
import re
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import (
    MAX_EMAX,
    ROUND_CEILING,
    ROUND_FLOOR,
    Context,
    Decimal,
    InvalidOperation,
)
from http import HTTPStatus
from string import Template
from typing import Any

import duckdb
from botocore.exceptions import BotoCoreError, ClientError
from foz_common.logging import get_logger
from foz_common.settings import Settings
from foz_datasets.registry import TOMBSTONE_COLUMN, DatasetSpec
from foz_lake import LakeClient
from foz_lake.duckdb import LakeConnectionError, connect, lake_url
from foz_lake.history import BatchStore, history_keys, history_latest

from foz_api.core.errors import ApiError, Problem
from foz_api.core.query import (
    SYNC_COLUMNS,
    Condition,
    Cursor,
    Match,
    Ordering,
    SyncWindow,
    check_fields,
    invalid,
    quote,
    select_columns,
)

COLLATION = "en_US"
MONTH_FORMAT = "%Y-%m"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MONTH_MARGIN = timedelta(days=1)
INTERRUPT_EVERY_SECONDS = 0.05
LAKE_ATTEMPTS = 2
NETWORK_WAITS = 5
INVALIDATED = "has been invalidated"
STAMP_TYPE = "TIMESTAMP WITH TIME ZONE"
ROW_ID_TYPE = "BIGINT"
TEXT_TYPE = "VARCHAR"
CHEAPER = (
    "Only updated_since or a cursor makes a history query read less; "
    "without them, export the dataset instead."
)
VALUE_ERRORS = (
    duckdb.DataError,
    duckdb.InvalidInputException,
    ValueError,
    OverflowError,
)
_DECIMAL = re.compile(r"DECIMAL\(\d+,\s*(\d+)\)")
_SELECT = Template(
    "SELECT ${columns} FROM latest WHERE ${where} ORDER BY ${order} LIMIT ${size}"
)
_OVER_LATEST = Template("WITH latest AS (${latest}) ${query}")

logger = get_logger(__name__)


@dataclass(frozen=True)
class ColdLimits:
    """What one request may use, and how many run at once.

    A request waits up to ``slot_wait_seconds`` for a slot and its query then
    runs for up to ``timeout_seconds``, so the longest answer takes their sum:
    25 seconds with the defaults.
    """

    timeout_seconds: float = 20.0
    slot_wait_seconds: float = 5.0
    max_concurrent: int = 2
    retry_after_seconds: int = 5


@dataclass(frozen=True)
class ColdPage:
    """One sync page: its rows and the position the next page starts from."""

    rows: list[dict[str, Any]]
    position: Cursor | None


@dataclass(frozen=True)
class ClientValue:
    """A value the client sent, what it is, and the type it must fit."""

    label: str
    value: Any
    kind: str


@dataclass(frozen=True)
class ColdQuery:
    """SQL over ``latest``, its parameters, and those the client sent."""

    sql: str
    args: tuple[Any, ...]
    client_values: tuple[ClientValue, ...]


class _Builder:
    def __init__(self, types: Mapping[str, str]) -> None:
        self.types = types
        self.args: list[Any] = []
        self.client_values: list[ClientValue] = []

    def add(self, value: Any) -> str:
        self.args.append(value)
        return f"${len(self.args)}"

    def client(self, label: str, value: Any, kind: str | None) -> str:
        mark = self.add(value)
        if kind is None:
            return mark
        self.client_values.append(ClientValue(label, value, kind))
        return f"CAST({mark} AS {kind})"

    def condition(self, condition: Condition) -> str:
        kind = self.types.get(condition.column)
        value = condition.value
        rounded = _on_scale(condition, kind)
        if rounded is not None:
            if condition.operator == "=" and rounded != value:
                return "FALSE"
            value = rounded
        column = quote(condition.column)
        if condition.operator != "=" and kind == TEXT_TYPE:
            column = f"{column} COLLATE {COLLATION}"
        mark = self.client(f"Filter {condition.column}", value, kind)
        return f"{column} {condition.operator} {mark}"

    def query(self, sql: str) -> ColdQuery:
        return ColdQuery(sql, tuple(self.args), tuple(self.client_values))


def _on_scale(condition: Condition, kind: str | None) -> Decimal | None:
    value = condition.value
    scale = _DECIMAL.fullmatch(kind or "")
    if scale is None or not isinstance(value, Decimal) or not value.is_finite():
        return None
    places = int(scale[1])
    rounding = ROUND_FLOOR if condition.operator == "<=" else ROUND_CEILING
    room = Context(prec=len(value.as_tuple().digits) + places + 1, Emax=MAX_EMAX)
    try:
        return value.quantize(Decimal((0, (1,), -places)), rounding, room)
    except InvalidOperation:
        return None


def _live() -> str:
    return f"{quote(TOMBSTONE_COLUMN)} IS NULL"


def cold_sync_query(
    window: SyncWindow,
    conditions: Sequence[Condition],
    types: Mapping[str, str],
    *,
    columns: str,
    include_deleted: bool,
) -> ColdQuery:
    """Return the query of one sync page of ``columns`` over the latest versions.

    ``types`` are the DuckDB types of the history columns. The lag applies only
    without ``window.through``; with it, ``latest`` holds no later version.
    """
    build = _Builder(types)
    where = ["TRUE"]
    if window.through is None:
        lag = build.add(float(window.lag_seconds))
        where = [f"updated_at <= now() - to_seconds({lag}::DOUBLE)"]
    if window.updated_since is not None:
        since = build.client("updated_since", window.updated_since, STAMP_TYPE)
        where.append(f"updated_at >= {since}")
    if window.cursor is not None:
        stamp = build.client("The cursor", window.cursor.updated_at, STAMP_TYPE)
        row = build.client("The cursor", window.cursor.row_id, ROW_ID_TYPE)
        where.append(
            f"(updated_at > {stamp} OR (updated_at = {stamp} AND row_id > {row}))"
        )
    if not include_deleted:
        where.append(_live())
    where += [build.condition(condition) for condition in conditions]
    size = build.add(window.limit)
    sql = _SELECT.substitute(
        columns=columns,
        where=" AND ".join(where),
        order="updated_at, row_id",
        size=size,
    )
    return build.query(sql)


def _order_terms(term: Ordering, types: Mapping[str, str]) -> list[str]:
    plain = term.sql()
    if types.get(term.column) != TEXT_TYPE:
        return [plain]
    column = quote(term.column)
    collated = plain.replace(column, f"{column} COLLATE {COLLATION}", 1)
    return [collated, plain]


@dataclass(frozen=True)
class Lookup:
    """The live rows a lookup reads, how many of them and in which order."""

    match: Match
    limit: int
    conditions: Sequence[Condition] = ()
    ordering: Sequence[Ordering] = ()


def cold_lookup_query(
    spec: DatasetSpec, lookup: Lookup, types: Mapping[str, str]
) -> ColdQuery:
    """Return the DuckDB query of the live latest versions a lookup selects.

    Like the hot lookup it asks for ``limit + 1`` rows, in ``ordering`` and
    then primary key order. ``types`` are the DuckDB types of the columns.
    """
    match = lookup.match
    build = _Builder(types)
    kind = next((types[name] for name in match.columns if name in types), None)
    key = build.client("The lookup value", match.value, kind)
    any_column = " OR ".join(f"{quote(column)} = {key}" for column in match.columns)
    where = [f"({any_column})", _live()]
    where += [f"{quote(column)} IS NULL" for column in match.null_columns]
    where += [build.condition(condition) for condition in lookup.conditions]
    size = build.add(lookup.limit + 1)
    order = [
        sql
        for term in (
            *lookup.ordering,
            *(Ordering(column) for column in spec.primary_key),
        )
        for sql in _order_terms(term, types)
    ]
    sql = _SELECT.substitute(
        columns=select_columns(spec, sync=False),
        where=" AND ".join(where),
        order=", ".join(order),
        size=size,
    )
    return build.query(sql)


def reachable_keys(keys: Sequence[str], window: SyncWindow) -> list[str]:
    """Return the history files that can hold a row of a sync page.

    No version in a file is newer than the file's batch month, which is counted
    in the timezone the export ran in; the margin of a day covers any timezone.
    """
    starts = [EPOCH]
    if window.updated_since is not None:
        starts.append(window.updated_since)
    if window.cursor is not None:
        starts.append(window.cursor.updated_at)
    first = (max(starts) - MONTH_MARGIN).astimezone(UTC).strftime(MONTH_FORMAT)
    return [key for key in keys if _batch_month(key) >= first]


def _batch_month(key: str) -> str:
    return key.rsplit("/", 2)[-2].partition("=")[2]


def unavailable(slug: str, detail: str, retry_after: int) -> ApiError:
    """Return a 503 error with ``Retry-After`` for a history request."""
    headers = (("Retry-After", str(retry_after)),)
    status = HTTPStatus.SERVICE_UNAVAILABLE
    return ApiError(Problem(status, slug, detail, headers=headers))


class _StoppedError(Exception):
    """Raised in a worker thread whose request no longer waits for it."""


class _Job:
    def __init__(self) -> None:
        self._stopped = threading.Event()
        self._connection: duckdb.DuckDBPyConnection | None = None

    def attach(self, connection: duckdb.DuckDBPyConnection) -> None:
        self._connection = connection
        self.check()

    def check(self) -> None:
        if self._stopped.is_set():
            raise _StoppedError

    def interrupt(self) -> None:
        self._stopped.set()
        if self._connection is not None:
            with contextlib.suppress(duckdb.Error):
                self._connection.interrupt()


_Rows = list[tuple[Any, ...]]
_Build = Callable[[Mapping[str, str]], ColdQuery]
_Select = Callable[[Sequence[str]], Sequence[str]]


@dataclass(frozen=True)
class _Read:
    spec: DatasetSpec
    build: _Build
    select: _Select
    through: datetime | None = None


@dataclass
class ColdReader:
    """Reads datasets from the history store; see the module docstring.

    ``root`` is the key prefix the lake objects live under ("" in production).
    The lake is opened on the first query, so a server without one still starts.
    """

    settings: Settings
    limits: ColdLimits = field(default_factory=ColdLimits)
    root: str = ""
    lake: BatchStore | None = None
    _connection: duckdb.DuckDBPyConnection | None = field(default=None, init=False)
    _opening: threading.Lock = field(default_factory=threading.Lock, init=False)
    _slots: asyncio.Semaphore = field(init=False)
    _threads: ThreadPoolExecutor = field(init=False)
    _stopping: set[asyncio.Task[None]] = field(
        default_factory=set[asyncio.Task[None]], init=False
    )

    def __post_init__(self) -> None:
        """Create the slots and the threads that bound concurrent queries."""
        self._slots = asyncio.Semaphore(self.limits.max_concurrent)
        self._threads = ThreadPoolExecutor(self.limits.max_concurrent, "foz-cold")

    async def sync_page(
        self,
        spec: DatasetSpec,
        window: SyncWindow,
        conditions: Sequence[Condition] = (),
        *,
        include_deleted: bool = False,
    ) -> ColdPage:
        """Return one page in ``(updated_at, row_id)`` order.

        ``include_deleted`` keeps tombstones, as the hot sync route does.
        """
        columns = select_columns(spec, sync=True)

        def build(types: Mapping[str, str]) -> ColdQuery:
            return cold_sync_query(
                window,
                conditions,
                types,
                columns=columns,
                include_deleted=include_deleted,
            )

        read = _Read(
            spec, build, lambda keys: reachable_keys(keys, window), window.through
        )
        names = (*spec.fields, *SYNC_COLUMNS)
        rows = [dict(zip(names, row, strict=True)) for row in await self._run(read)]
        if not rows:
            return ColdPage([], window.cursor)
        last = rows[-1]
        return ColdPage(rows, Cursor(last["updated_at"], int(last["row_id"])))

    async def lookup(
        self,
        spec: DatasetSpec,
        match: Match,
        *,
        limit: int,
        conditions: Sequence[Condition] = (),
        ordering: Sequence[Ordering] = (),
    ) -> list[dict[str, Any]]:
        """Return up to ``limit + 1`` live rows, as the hot lookup query does."""
        check_fields(spec, [*match.null_columns, *(term.column for term in ordering)])
        wanted = Lookup(match, limit, conditions, ordering)
        read = _Read(spec, lambda types: cold_lookup_query(spec, wanted, types), list)
        rows = await self._run(read)
        return [dict(zip(spec.fields, row, strict=True)) for row in rows]

    async def close(self) -> None:
        """Wait for running queries to stop and close the connection."""
        await asyncio.gather(*self._stopping)
        await asyncio.to_thread(self._threads.shutdown)
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    async def _run(self, read: _Read) -> _Rows:
        loop = asyncio.get_running_loop()
        await self._take_slot()
        job = _Job()
        future = loop.run_in_executor(self._threads, self._query, read, job)
        future.add_done_callback(lambda _: self._slots.release())
        try:
            await asyncio.wait({future}, timeout=self.limits.timeout_seconds)
        finally:
            if not future.done():
                job.interrupt()
                task = asyncio.create_task(_interrupt(future, job))
                self._stopping.add(task)
                task.add_done_callback(self._stopping.discard)
        if not future.done():
            raise self._timed_out(read.spec)
        try:
            return future.result()
        except (
            duckdb.Error,
            LakeConnectionError,
            BotoCoreError,
            ClientError,
        ) as error:
            raise self._failed(read.spec, error) from None

    async def _take_slot(self) -> None:
        try:
            async with asyncio.timeout(self.limits.slot_wait_seconds):
                await self._slots.acquire()
        except TimeoutError:
            detail = "Too many history queries are running; retry shortly."
            retry_after = self.limits.retry_after_seconds
            raise unavailable("history-busy", detail, retry_after) from None

    def _timed_out(self, spec: DatasetSpec) -> ApiError:
        seconds = self.limits.timeout_seconds
        logger.warning("history query of %s passed %s seconds", spec.name, seconds)
        detail = (
            f"The history query of {spec.name} took longer than {seconds:g} "
            f"seconds. {CHEAPER}"
        )
        extensions = {"dataset": spec.name, "timeout_seconds": seconds}
        status = HTTPStatus.GATEWAY_TIMEOUT
        return ApiError(
            Problem(status, "history-timeout", detail, extensions=extensions)
        )

    def _failed(self, spec: DatasetSpec, error: Exception) -> ApiError:
        kind = type(error).__name__
        logger.error("history query of %s failed: %s", spec.name, kind)
        retry_after = self.limits.retry_after_seconds
        if isinstance(error, duckdb.OutOfMemoryException):
            detail = (
                f"The history query of {spec.name} needs more memory than "
                f"allowed. {CHEAPER}"
            )
            return unavailable("history-too-large", detail, retry_after)
        detail = f"The history of {spec.name} is not available now; retry shortly."
        return unavailable("history-unavailable", detail, retry_after)

    def _open(self) -> tuple[duckdb.DuckDBPyConnection, BatchStore]:
        with self._opening:
            wait = self.limits.timeout_seconds / NETWORK_WAITS
            if self._connection is None:
                connection = connect(self.settings)
                for statement in (
                    "SET GLOBAL timezone = 'UTC'",
                    "SET GLOBAL default_null_order = 'nulls_last_on_asc_first_on_desc'",
                    f"SET GLOBAL http_timeout = {max(1, int(wait))}",
                    "SET GLOBAL http_retries = 1",
                ):
                    connection.execute(statement)
                self._connection = connection
            if self.lake is None:
                self.lake = LakeClient.from_settings(
                    self.settings, timeout_s=wait, max_attempts=LAKE_ATTEMPTS
                )
            return self._connection, self.lake

    def _discard(self, broken: duckdb.DuckDBPyConnection) -> None:
        with self._opening:
            if self._connection is broken:
                self._connection = None

    def _query(self, read: _Read, job: _Job) -> _Rows:
        shared, lake = self._open()
        job.check()
        keys = read.select(history_keys(lake, read.spec.name, self.root))
        job.check()
        try:
            with shared.cursor() as connection:
                job.attach(connection)
                return self._rows(connection, read, keys, job)
        except duckdb.Error as error:
            if _is_fatal(error):
                self._discard(shared)
            raise

    def _rows(
        self,
        connection: duckdb.DuckDBPyConnection,
        read: _Read,
        keys: Sequence[str],
        job: _Job,
    ) -> _Rows:
        latest = history_latest(
            connection,
            [f"{self.root}{key}" for key in keys],
            read.spec.primary_key,
            lambda key: lake_url(self.settings, key),
            read.through,
        )
        if latest is None:
            return []
        types = {
            name: str(kind)
            for name, kind in zip(latest.columns, latest.types, strict=True)
        }
        query = read.build(types)
        for sent in query.client_values:
            job.check()
            _check_value(connection, sent)
        job.check()
        sql = _OVER_LATEST.substitute(latest=latest.sql_query(), query=query.sql)
        return connection.execute(sql, list(query.args)).fetchall()


def _is_fatal(error: duckdb.Error) -> bool:
    fatal = isinstance(error, duckdb.FatalException | duckdb.InternalException)
    return fatal or INVALIDATED in str(error)


def _check_value(connection: duckdb.DuckDBPyConnection, sent: ClientValue) -> None:
    try:
        connection.execute(f"SELECT CAST($1 AS {sent.kind})", [sent.value])
    except VALUE_ERRORS as error:
        if isinstance(error, duckdb.Error) and _is_fatal(error):
            raise
        msg = f"{sent.label} is out of range for a {sent.kind.lower()} value."
        raise invalid(msg) from None


async def _interrupt(future: asyncio.Future[_Rows], job: _Job) -> None:
    while not future.done():
        job.interrupt()
        await asyncio.wait({future}, timeout=INTERRUPT_EVERY_SECONDS)
    error = future.exception()
    if error is not None:
        logger.debug("stopped a history query: %s", type(error).__name__)
