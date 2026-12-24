"""Dataset queries built from the registry: filters, cursor and SQL.

Nothing here is written per dataset. A :class:`DatasetSpec` says which columns
may leave the API (``fields``) and which may filter (``filters``); this module
turns it into SQL with bound parameters. Identifiers come from the validated
registry and are quoted; values are never put in the SQL text.

Sync pages are ordered by ``(updated_at, row_id)`` and continue from a cursor,
the base64url of ``<updated_at>|<row_id>``, with ``|full`` after it when it
belongs to the full feed (:mod:`foz_api.core.routing`); there is no OFFSET. Gold sets
``updated_at`` to the start of the dbt transaction that wrote the row, so a
long transaction can commit rows older than rows readers already saw. A sync
page therefore never reaches past ``now() - sync_lag_seconds``: a cursor
beyond that point is never handed out, which makes each row appear exactly
once as long as a transaction commits within the lag. A soft-deleted row is a
row like any other with ``deleted_at`` set (a tombstone), so a client learns
of deletions through the same cursor; the lookup routes hide tombstones.
"""

import asyncio
import base64
import binascii
import json
import re
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from http import HTTPStatus
from string import Template
from typing import Any

import asyncpg
from foz_datasets.registry import (
    CURSOR_COLUMNS,
    TOMBSTONE_COLUMN,
    DatasetRegistry,
    DatasetSpec,
)

from foz_api.core.errors import ApiError, Problem

PLAN_ORDER = ("free", "essential", "pro", "scale")
DEFAULT_LIMIT = 100
MAX_JSON_LIMIT = 1000
MAX_NDJSON_LIMIT = 50_000
NDJSON_TYPE = "application/x-ndjson"
SYNC_COLUMNS = (*CURSOR_COLUMNS, TOMBSTONE_COLUMN)
RANGE_OPERATORS = {"__gte": ">=", "__lte": "<="}
PREFETCH = 1000
BAD_CURSOR = "The cursor is not valid."
CURSOR_SEPARATOR = "|"
FULL_MARK = "full"
CNPJ_CHARACTERS = re.compile(r"[0-9A-Za-z./ -]*")
CNPJ_SEPARATORS = re.compile(r"[./ -]")
CNPJ_PATTERN = re.compile(r"^[0-9A-Z]{12}[0-9]{2}$")
CNPJ_ROOT_LENGTH = 8
CNPJ_BRANCH_LENGTH = 12
_INTEGER_TYPES = frozenset({"smallint", "integer", "bigint"})
_NUMERIC_TYPES = frozenset({"numeric", "real", "double precision"})
_TIMESTAMPTZ = "timestamp with time zone"
_TIMESTAMP_TYPES = frozenset({_TIMESTAMPTZ, "timestamp without time zone"})
_SYNC = Template(
    "SELECT ${columns} FROM ${table} WHERE ${where} "
    "ORDER BY updated_at, row_id LIMIT ${size}"
)
_LOOKUP = Template(
    "SELECT ${columns} FROM ${table} WHERE ${where} ORDER BY ${order} LIMIT ${size}"
)
_AGGREGATE = Template(
    "SELECT coalesce(sum(${total}), 0) AS total, "
    "count(DISTINCT ${distinct}) AS distinct_count FROM ${table} WHERE ${where}"
)
_COLUMN_TYPES = """
SELECT column_name, data_type FROM information_schema.columns
WHERE table_schema = $1 AND table_name = $2
"""
_TABLES_TYPES = """
SELECT table_schema, table_name, column_name, data_type
FROM information_schema.columns
WHERE (table_schema, table_name) IN (
    SELECT * FROM unnest($1::text[], $2::text[])
)
"""


def invalid(detail: str, slug: str = "invalid-request", **extra: Any) -> ApiError:
    """Return an error for a request the API cannot serve as written."""
    status = HTTPStatus.BAD_REQUEST if slug == "invalid-cursor" else 422
    return ApiError(Problem(status, slug, detail, extensions=dict(extra)))


def plan_rank(tier: str) -> int:
    """Return the rank of a tier; a tier outside the named ones ranks as free."""
    return PLAN_ORDER.index(tier) if tier in PLAN_ORDER else 0


def require_plan(spec: DatasetSpec, tier: str) -> None:
    """Raise a 403 unless ``tier`` is at least the dataset's ``min_plan``."""
    if plan_rank(tier) < plan_rank(spec.min_plan):
        detail = f"Dataset {spec.name} needs the {spec.min_plan} plan or above."
        raise ApiError(
            Problem(
                HTTPStatus.FORBIDDEN,
                "plan-required",
                detail,
                extensions={"dataset": spec.name, "min_plan": spec.min_plan},
            )
        )


@dataclass(frozen=True)
class Cursor:
    """A position in a dataset: the last row a client received.

    ``full`` marks a position in the full feed, which holds the history too.
    """

    updated_at: datetime
    row_id: int
    full: bool = False


def encode_cursor(position: Cursor) -> str:
    """Return the opaque cursor of a position."""
    updated = position.updated_at.astimezone(UTC).isoformat()
    parts = [updated, str(position.row_id), *([FULL_MARK] if position.full else [])]
    raw = CURSOR_SEPARATOR.join(parts).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(value: str) -> Cursor:
    """Return the position of a cursor, raising a 400 if it is not one."""
    try:
        padded = value + "=" * (-len(value) % 4)
        text = base64.urlsafe_b64decode(padded.encode()).decode()
        stamp, number, *mark = text.split(CURSOR_SEPARATOR)
        position = Cursor(datetime.fromisoformat(stamp), int(number), bool(mark))
    except (ValueError, binascii.Error, UnicodeDecodeError) as error:
        raise invalid(BAD_CURSOR, "invalid-cursor") from error
    if position.updated_at.tzinfo is None or mark not in ([], [FULL_MARK]):
        raise invalid(BAD_CURSOR, "invalid-cursor")
    return position


def wants_ndjson(accept: str | None) -> bool:
    """Return whether an Accept header asks for NDJSON."""
    if not accept:
        return False
    return any(
        part.split(";", 1)[0].strip().lower() == NDJSON_TYPE
        for part in accept.split(",")
    )


def page_limit(
    requested: int | None, *, ndjson: bool, ndjson_maximum: int = MAX_NDJSON_LIMIT
) -> int:
    """Return the page size, raising a 422 above what the format allows."""
    maximum = ndjson_maximum if ndjson else MAX_JSON_LIMIT
    size = requested if requested is not None else min(DEFAULT_LIMIT, maximum)
    if size < 1 or size > maximum:
        detail = f"limit must be between 1 and {maximum} for this format."
        raise invalid(detail, maximum=maximum)
    return size


def quote(name: str) -> str:
    """Return a registry identifier as a quoted SQL identifier."""
    return '"' + name.replace('"', '""') + '"'


def is_text(data_type: str) -> bool:
    """Return whether :func:`coerce` keeps a value of this column type as text."""
    typed = _INTEGER_TYPES | _NUMERIC_TYPES | _TIMESTAMP_TYPES | {"date", "boolean"}
    return data_type not in typed


def coerce(value: str, data_type: str, name: str) -> Any:
    """Return ``value`` as the Python type asyncpg needs for a column type."""
    try:
        if data_type in _INTEGER_TYPES:
            return int(value)
        if data_type in _NUMERIC_TYPES:
            return Decimal(value)
        if data_type == "date":
            return date.fromisoformat(value)
        if data_type in _TIMESTAMP_TYPES:
            return as_timestamp(datetime.fromisoformat(value), data_type)
        if data_type == "boolean":
            return _boolean(value)
    except (ValueError, InvalidOperation) as error:
        msg = f"Filter {name} expects a {data_type} value, got {value!r}."
        raise invalid(msg) from error
    return value


def as_timestamp(moment: datetime, data_type: str) -> datetime:
    """Return ``moment`` as asyncpg needs it: aware for timestamptz, else naive UTC."""
    if data_type == _TIMESTAMPTZ:
        return moment if moment.tzinfo else moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC).replace(tzinfo=None) if moment.tzinfo else moment


def _boolean(value: str) -> bool:
    lowered = value.lower()
    if lowered in {"true", "1"}:
        return True
    if lowered in {"false", "0"}:
        return False
    raise ValueError(value)


def cnpj_filter(value: str, operator: str, name: str) -> str:
    """Return the value of a filter on a CNPJ column as the column holds it.

    Mirrors the ``cnpj()`` macro of ``transform/macros/parsing.sql``, which every
    CNPJ column goes through: punctuation is dropped, letters are uppercased and
    an equality needs the macro's pattern. Like the macro it checks the shape
    only, not the check digits, so every stored value can be asked for. Unlike
    the macro it refuses a character a CNPJ is not written with.

    A bound of a range is a CNPJ, its root (8 characters) or its root and branch
    (12). A short ``<=`` bound includes every CNPJ under it, so it is padded to
    the highest one; a short ``>=`` bound already sorts before all of them.
    Anything else raises a 422.
    """
    if not CNPJ_CHARACTERS.fullmatch(value.strip()):
        msg = (
            f"Filter {name} takes a CNPJ: only letters, digits, spaces and the "
            "punctuation . / - are allowed."
        )
        raise invalid(msg)
    text = CNPJ_SEPARATORS.sub("", value.strip()).upper()
    if CNPJ_PATTERN.fullmatch(text):
        return text
    if operator == "=":
        msg = f"Filter {name} takes a CNPJ: 14 characters, punctuation allowed."
        raise invalid(msg)
    if len(text) not in (CNPJ_ROOT_LENGTH, CNPJ_BRANCH_LENGTH):
        msg = (
            f"Filter {name} takes a CNPJ root (8 characters), a root and branch "
            "(12) or a full CNPJ (14), punctuation allowed."
        )
        raise invalid(msg)
    if operator == "<=":
        return text.ljust(CNPJ_BRANCH_LENGTH, "Z") + "99"
    return text


@dataclass(frozen=True)
class Condition:
    """One ``column <operator> value`` test taken from a query parameter."""

    column: str
    operator: str
    value: Any


def parse_filters(
    spec: DatasetSpec,
    params: Sequence[tuple[str, str]],
    types: Mapping[str, str],
    reserved: frozenset[str],
) -> list[Condition]:
    """Return the filters of query parameters, raising a 422 for any other one.

    A filter ``f`` listed in the registry is ``f=value``; ``f__gte`` and
    ``f__lte`` bound it from below and above. ``reserved`` names are not
    filters (``cursor``, ``limit``, ...). Every other parameter is rejected, so
    a column outside ``filters`` can never be probed. A value of a CNPJ column
    is read by :func:`cnpj_filter`.
    """
    allowed: dict[str, tuple[str, str]] = {}
    for column in spec.filters:
        allowed[column] = (column, "=")
        for suffix, operator in RANGE_OPERATORS.items():
            allowed[f"{column}{suffix}"] = (column, operator)
    cnpjs = {key.column for key in spec.entity_keys if key.type == "cnpj"}
    conditions: list[Condition] = []
    seen: set[str] = set()
    for name, value in params:
        if name in reserved:
            continue
        if name not in allowed:
            msg = f"Unknown parameter {name!r}."
            raise invalid(msg, allowed=sorted({*allowed, *reserved}))
        if name in seen:
            msg = f"Parameter {name!r} was sent more than once."
            raise invalid(msg)
        seen.add(name)
        column, operator = allowed[name]
        data_type = types.get(column, "text")
        if column in cnpjs:
            typed = cnpj_filter(value, operator, name)
        else:
            typed = coerce(value, data_type, name)
        conditions.append(Condition(column, operator, typed))
    return conditions


@dataclass(frozen=True)
class Query:
    """SQL text and its parameters."""

    sql: str
    args: tuple[Any, ...]


class _Builder:
    def __init__(self) -> None:
        self.args: list[Any] = []

    def add(self, value: Any) -> str:
        self.args.append(value)
        return f"${len(self.args)}"

    def conditions(self, conditions: Sequence[Condition]) -> list[str]:
        return [
            f"{quote(c.column)} {c.operator} {self.add(c.value)}" for c in conditions
        ]


def select_columns(spec: DatasetSpec, *, sync: bool) -> str:
    """Return the SELECT list: the dataset's fields, plus sync columns if ``sync``."""
    names = (*spec.fields, *SYNC_COLUMNS) if sync else spec.fields
    return ", ".join(quote(name) for name in names)


@dataclass(frozen=True)
class SyncWindow:
    """Where a sync page starts and how far it may reach.

    ``through`` is the last ``updated_at`` served; without it the lag decides.
    """

    limit: int
    lag_seconds: float
    cursor: Cursor | None = None
    updated_since: datetime | None = None
    through: datetime | None = None


def sync_query(
    spec: DatasetSpec, window: SyncWindow, conditions: Sequence[Condition] = ()
) -> Query:
    """Return the query of one sync page, in ``(updated_at, row_id)`` order."""
    build = _Builder()
    if window.through is None:
        lag = build.add(float(window.lag_seconds))
        end = f"now() - make_interval(secs => {lag}::double precision)"
    else:
        end = build.add(window.through)
    where = [f"updated_at <= {end}"]
    if window.updated_since is not None:
        where.append(f"updated_at >= {build.add(window.updated_since)}")
    if window.cursor is not None:
        stamp = build.add(window.cursor.updated_at)
        row = build.add(window.cursor.row_id)
        where.append(f"(updated_at, row_id) > ({stamp}, {row})")
    where += build.conditions(conditions)
    size = build.add(window.limit)
    sql = _SYNC.substitute(
        columns=select_columns(spec, sync=True),
        table=spec.table,
        where=" AND ".join(where),
        size=size,
    )
    return Query(sql, tuple(build.args))


@dataclass(frozen=True)
class Ordering:
    """One ``ORDER BY`` term of a lookup: a dataset field and its direction."""

    column: str
    descending: bool = False
    nulls_last: bool = False

    def sql(self) -> str:
        """Return the term as SQL."""
        direction = " DESC" if self.descending else ""
        nulls = " NULLS LAST" if self.nulls_last else ""
        return f"{quote(self.column)}{direction}{nulls}"


def check_fields(spec: DatasetSpec, names: Sequence[str]) -> None:
    """Raise a ValueError if a name is not one of the dataset's fields."""
    unknown = [name for name in names if name not in spec.fields]
    if unknown:
        msg = f"{spec.name} has no field {unknown[0]!r}."
        raise ValueError(msg)


@dataclass(frozen=True)
class Match:
    """Which live rows a lookup reads.

    Rows where any of ``columns`` equals ``value``, not soft-deleted, and with
    every column of ``null_columns`` null.
    """

    columns: Sequence[str]
    value: str
    null_columns: Sequence[str] = ()


def _live_where(build: _Builder, spec: DatasetSpec, match: Match) -> list[str]:
    check_fields(spec, match.null_columns)
    key = build.add(match.value)
    any_column = " OR ".join(f"{quote(column)} = {key}" for column in match.columns)
    where = [f"({any_column})", f"{quote(TOMBSTONE_COLUMN)} IS NULL"]
    where += [f"{quote(column)} IS NULL" for column in match.null_columns]
    return where


def lookup_query(
    spec: DatasetSpec,
    match: Match,
    *,
    limit: int,
    conditions: Sequence[Condition] = (),
    ordering: Sequence[Ordering] = (),
) -> Query:
    """Return the live rows of a dataset that ``match`` selects.

    Asks for ``limit + 1`` rows, so the caller can tell whether more exist.
    Rows come in ``ordering`` first and in primary key order after it.
    """
    check_fields(spec, [term.column for term in ordering])
    build = _Builder()
    where = _live_where(build, spec, match)
    where += build.conditions(conditions)
    size = build.add(limit + 1)
    order = ", ".join(
        [*(term.sql() for term in ordering), *(quote(c) for c in spec.primary_key)]
    )
    sql = _LOOKUP.substitute(
        columns=select_columns(spec, sync=False),
        table=spec.table,
        where=" AND ".join(where),
        order=order,
        size=size,
    )
    return Query(sql, tuple(build.args))


def aggregate_query(
    spec: DatasetSpec, match: Match, *, total: str, distinct: str
) -> Query:
    """Return one row: the sum of ``total`` and the distinct count of ``distinct``.

    Over the live rows ``match`` selects; the sum is 0 when no row matches. The
    result columns are ``total`` and ``distinct_count``.
    """
    check_fields(spec, [total, distinct])
    build = _Builder()
    where = _live_where(build, spec, match)
    sql = _AGGREGATE.substitute(
        total=quote(total),
        distinct=quote(distinct),
        table=spec.table,
        where=" AND ".join(where),
    )
    return Query(sql, tuple(build.args))


def _json_default(value: object) -> str:
    if isinstance(value, datetime | date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return str(value)


def encode_json(document: object) -> bytes:
    """Return compact JSON; timestamps are ISO 8601, decimals are strings."""
    return json.dumps(
        document, default=_json_default, separators=(",", ":"), ensure_ascii=False
    ).encode()


def record_dict(
    spec: DatasetSpec, record: asyncpg.Record, *, sync: bool
) -> dict[str, Any]:
    """Return a row as a dict of the dataset's fields, and sync columns if ``sync``."""
    names = (*spec.fields, *SYNC_COLUMNS) if sync else spec.fields
    return {name: record[name] for name in names}


def position_of(record: asyncpg.Record) -> Cursor:
    """Return the cursor position of a sync row."""
    return Cursor(record["updated_at"], int(record["row_id"]))


class RowStream:
    """Rows of one query, read in batches through a server-side cursor.

    The connection and its transaction stay open until :meth:`close`, so memory
    holds one batch, not the page.
    """

    def __init__(
        self,
        connection: asyncpg.pool.PoolConnectionProxy,
        pool: asyncpg.Pool,
        cursor: Any,
        transaction: Any,
    ) -> None:
        self._connection = connection
        self._pool = pool
        self._cursor = cursor
        self._transaction = transaction
        self._closed = False

    @classmethod
    async def open(
        cls, pool: asyncpg.Pool, query: Query, timeout: float | None = None
    ) -> "RowStream":
        """Acquire a connection, within ``timeout`` seconds, and open a cursor."""
        connection = await pool.acquire(timeout=timeout)
        transaction = connection.transaction(readonly=True)
        try:
            await transaction.start()
            cursor = await connection.cursor(query.sql, *query.args)
        except BaseException:
            try:
                await transaction.rollback()
            finally:
                await pool.release(connection)
            raise
        return cls(connection, pool, cursor, transaction)

    async def next_batch(self) -> list[asyncpg.Record]:
        """Return the next batch of rows; empty at the end."""
        rows: list[asyncpg.Record] = await self._cursor.fetch(PREFETCH)
        return rows

    async def batches(self) -> AsyncIterator[list[asyncpg.Record]]:
        """Iterate over the remaining batches."""
        while batch := await self.next_batch():
            yield batch

    async def close(self) -> None:
        """End the transaction and give the connection back; safe to repeat."""
        if self._closed:
            return
        self._closed = True
        try:
            await self._transaction.rollback()
        finally:
            await self._pool.release(self._connection)


@dataclass
class DatasetAccess:
    """What dataset routes read: the pool, the registry and the sync lag."""

    pool: asyncpg.Pool
    registry: DatasetRegistry
    sync_lag_seconds: float = 300.0
    max_streams: int = 4
    acquire_timeout_seconds: float = 5.0
    retry_after_seconds: int = 1
    _slots: asyncio.Semaphore = field(init=False)
    _types: dict[str, dict[str, str]] = field(default_factory=dict[str, dict[str, str]])
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def __post_init__(self) -> None:
        """Create the slots that bound concurrent streams."""
        self._slots = asyncio.Semaphore(self.max_streams)

    def check_stream_capacity(self) -> None:
        """Raise a 503 with ``Retry-After`` when every stream slot is taken."""
        if self._slots.locked():
            raise ApiError(
                Problem(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    "streams-busy",
                    "Too many streams are open; retry shortly.",
                    headers=(("Retry-After", str(self.retry_after_seconds)),),
                )
            )

    @asynccontextmanager
    async def stream_slot(self) -> AsyncGenerator[None]:
        """Hold one stream slot for the duration of the block."""
        async with self._slots:
            yield

    async def column_types(self, spec: DatasetSpec) -> dict[str, str]:
        """Return the SQL type of each column of a dataset's table, cached."""
        cached = self._types.get(spec.name)
        if cached is not None:
            return cached
        async with self._lock:
            rows = await self.pool.fetch(
                _COLUMN_TYPES, spec.schema_name, spec.table_name
            )
            found = {str(row["column_name"]): str(row["data_type"]) for row in rows}
            if found:
                self._types[spec.name] = found
            return found

    async def all_column_types(self) -> dict[str, dict[str, str]]:
        """Return the column types of every dataset, reading missing ones at once.

        A dataset whose table does not exist maps to an empty dict and is not
        cached, so it is read again once the table exists.
        """
        async with self._lock:
            missing = [spec for spec in self.registry if spec.name not in self._types]
            if missing:
                rows = await self.pool.fetch(
                    _TABLES_TYPES,
                    [spec.schema_name for spec in missing],
                    [spec.table_name for spec in missing],
                )
                for spec in missing:
                    found = {
                        str(row["column_name"]): str(row["data_type"])
                        for row in rows
                        if row["table_schema"] == spec.schema_name
                        and row["table_name"] == spec.table_name
                    }
                    if found:
                        self._types[spec.name] = found
            return {spec.name: self._types.get(spec.name, {}) for spec in self.registry}
