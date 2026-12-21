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

Soft-deleted rows are hidden unless a sync page asks for them.

DuckDB runs in worker threads, over one connection whose memory limit all
requests share, and at most ``max_concurrent`` at a time. A query past its time
limit, or whose caller went away, is interrupted, and its slot stays taken
until its thread stops. Text ranges and text order use the ``en_US`` collation,
as the Postgres database does.
"""

import asyncio
import contextlib
import math
import threading
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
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
    Query,
    SyncWindow,
    check_fields,
    quote,
    select_columns,
)

LATEST = "latest"
COLLATION = "en_US"
MONTH_FORMAT = "%Y-%m"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MONTH_MARGIN = timedelta(days=1)
INTERRUPT_EVERY_SECONDS = 0.05
SESSION_STATEMENTS = (
    "SET timezone = 'UTC'",
    "SET default_null_order = 'nulls_last_on_asc_first_on_desc'",
)
_SELECT = Template(
    "SELECT ${columns} FROM ${table} WHERE ${where} ORDER BY ${order} LIMIT ${size}"
)

logger = get_logger(__name__)


@dataclass(frozen=True)
class ColdLimits:
    """What one request may use: its seconds, and how many run at once."""

    timeout_seconds: float = 20.0
    max_concurrent: int = 2
    retry_after_seconds: int = 5


@dataclass(frozen=True)
class ColdPage:
    """One sync page: its rows and the position the next page starts from."""

    rows: list[dict[str, Any]]
    position: Cursor | None


class _Builder:
    def __init__(self) -> None:
        self.args: list[Any] = []

    def add(self, value: Any) -> str:
        self.args.append(value)
        return f"${len(self.args)}"

    def condition(self, condition: Condition) -> str:
        column = quote(condition.column)
        if condition.operator != "=" and isinstance(condition.value, str):
            column = f"{column} COLLATE {COLLATION}"
        return f"{column} {condition.operator} {self.add(condition.value)}"


def _live() -> str:
    return f"{quote(TOMBSTONE_COLUMN)} IS NULL"


def cold_sync_query(
    spec: DatasetSpec,
    window: SyncWindow,
    conditions: Sequence[Condition] = (),
    *,
    include_deleted: bool = False,
) -> Query:
    """Return the DuckDB query of one sync page over the latest versions."""
    build = _Builder()
    lag = build.add(float(window.lag_seconds))
    where = [f"updated_at <= now() - to_seconds({lag}::DOUBLE)"]
    if window.updated_since is not None:
        where.append(f"updated_at >= {build.add(window.updated_since)}")
    if window.cursor is not None:
        stamp = build.add(window.cursor.updated_at)
        row = build.add(window.cursor.row_id)
        where.append(
            f"(updated_at > {stamp} OR (updated_at = {stamp} AND row_id > {row}))"
        )
    if not include_deleted:
        where.append(_live())
    where += [build.condition(condition) for condition in conditions]
    size = build.add(window.limit)
    sql = _SELECT.substitute(
        columns=select_columns(spec, sync=True),
        table=LATEST,
        where=" AND ".join(where),
        order="updated_at, row_id",
        size=size,
    )
    return Query(sql, tuple(build.args))


def _order_terms(term: Ordering, types: Mapping[str, str]) -> list[str]:
    plain = term.sql()
    if types.get(term.column) != "VARCHAR":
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
) -> Query:
    """Return the DuckDB query of the live latest versions a lookup selects.

    Like the hot lookup it asks for ``limit + 1`` rows, in ``ordering`` and
    then primary key order. ``types`` are the DuckDB types of the columns.
    """
    match = lookup.match
    build = _Builder()
    key = build.add(match.value)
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
        table=LATEST,
        where=" AND ".join(where),
        order=", ".join(order),
        size=size,
    )
    return Query(sql, tuple(build.args))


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


def _unavailable(slug: str, detail: str, retry_after: int) -> ApiError:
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
_Build = Callable[[Mapping[str, str]], Query]
_Select = Callable[[Sequence[str]], Sequence[str]]


@dataclass(frozen=True)
class _Read:
    spec: DatasetSpec
    build: _Build
    select: _Select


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
        query = cold_sync_query(
            spec, window, conditions, include_deleted=include_deleted
        )
        read = _Read(spec, lambda _: query, lambda keys: reachable_keys(keys, window))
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
        deadline = loop.time() + self.limits.timeout_seconds
        await self._take_slot(deadline)
        job = _Job()
        future = loop.run_in_executor(self._threads, self._query, read, job)
        future.add_done_callback(lambda _: self._slots.release())
        try:
            await asyncio.wait({future}, timeout=max(0.0, deadline - loop.time()))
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

    async def _take_slot(self, deadline: float) -> None:
        try:
            async with asyncio.timeout_at(deadline):
                await self._slots.acquire()
        except TimeoutError:
            detail = "Too many history queries are running; retry shortly."
            retry_after = self.limits.retry_after_seconds
            raise _unavailable("history-busy", detail, retry_after) from None

    def _timed_out(self, spec: DatasetSpec) -> ApiError:
        seconds = self.limits.timeout_seconds
        logger.warning("history query of %s passed %s seconds", spec.name, seconds)
        detail = (
            f"The history query of {spec.name} took longer than {seconds:g} "
            "seconds. Narrow it, or export the dataset instead."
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
                "allowed. Narrow it, or export the dataset instead."
            )
            return _unavailable("history-too-large", detail, retry_after)
        detail = f"The history of {spec.name} is not available now; retry shortly."
        return _unavailable("history-unavailable", detail, retry_after)

    def _open(self) -> tuple[duckdb.DuckDBPyConnection, BatchStore]:
        with self._opening:
            if self._connection is None:
                connection = connect(self.settings)
                seconds = math.ceil(self.limits.timeout_seconds)
                connection.execute(f"SET GLOBAL http_timeout = {seconds}")
                self._connection = connection
            if self.lake is None:
                self.lake = LakeClient.from_settings(self.settings)
            return self._connection, self.lake

    def _query(self, read: _Read, job: _Job) -> _Rows:
        shared, lake = self._open()
        spec = read.spec
        keys = read.select(history_keys(lake, spec.name, self.root))
        with shared.cursor() as connection:
            job.attach(connection)
            for statement in SESSION_STATEMENTS:
                connection.execute(statement)
            latest = history_latest(
                connection,
                [f"{self.root}{key}" for key in keys],
                spec.primary_key,
                lambda key: lake_url(self.settings, key),
            )
            if latest is None:
                return []
            job.check()
            types = {
                name: str(kind)
                for name, kind in zip(latest.columns, latest.types, strict=True)
            }
            latest.create_view(LATEST)
            query = read.build(types)
            job.check()
            return connection.execute(query.sql, list(query.args)).fetchall()


async def _interrupt(future: asyncio.Future[_Rows], job: _Job) -> None:
    while not future.done():
        job.interrupt()
        await asyncio.wait({future}, timeout=INTERRUPT_EVERY_SECONDS)
    error = future.exception()
    if error is not None:
        logger.debug("stopped a history query: %s", type(error).__name__)
