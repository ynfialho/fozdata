"""``foz prune <dataset>``: Postgres rows older than the hot window, once in history.

A dataset with a ``hot_window`` keeps only the recent slice in Postgres. This
command deletes the rows outside it, the cold rows, in batches of
``--batch-size`` rows, one Postgres transaction per batch to keep the WAL
small. A row is cold when it fails the publish hot condition: the window
column is before the window start, or null while the registry says null is
not hot. The window start is measured from the ``now()`` of the first
transaction, as a date in the configured timezone, exactly as publish does. A
dataset without a hot window prunes nothing.

Only live rows are pruned. A row with ``deleted_at`` set stays: sync clients
learn of a deletion from that row, and pruning does not set ``deleted_at``, so
they never see a pruned row as deleted.

A cold row is deleted only when its latest version is in the history files of
the lake, ``history/<dataset>/``. Staging batches do not count, and neither
does a version that only a committed staging batch holds. The version is the
latest history row of the key, and it must have the same ``row_id``,
``updated_at`` and ``row_hash`` as the Postgres row, and no ``deleted_at``. Any
row that fails the check aborts its batch with nothing deleted in it, and the
message points to ``foz history <dataset>`` or ``foz history <dataset>
--backfill``. Batches deleted before that one stay deleted.

Each batch transaction takes the table lock publish takes, ``share row
exclusive``, and only then reads its rows and checks them, so a publish cannot
change a row between the check and the delete. The history files are listed
again in every batch, and read again when the list changed.

The dataset, and every dataset pruned with it, must have a row in
``_foz_history_state``, which a successful ``foz history <dataset> --backfill``
writes: without one nothing says how far history is complete, so the run is
refused, with ``--dry-run`` too.

``--dry-run`` reads the same rows without the lock and deletes nothing: it
counts the cold rows and how many of them are in history.

Run it only for a dataset whose Postgres gold is fed by ``foz publish`` alone:
a Postgres-target ``foz transform`` after a prune re-inserts the pruned rows
with new row_ids.

After a row is pruned, a later upstream correction or deletion of it comes
back: ``foz publish`` writes it to Postgres, as a corrected row or a tombstone,
with a new ``updated_at``, so sync clients that already hold the row receive
it through the same cursor. A corrected live row is cold again and goes at the
next prune once ``foz history`` has exported its batch; until then it aborts
its batch like any row missing from history. A tombstone stays.

A dataset without a hot_window that the registry says is ``pruned_with`` a
windowed dataset, such as procurement_items, follows its parent: the live rows
whose join key matches a pruned row go in the same transaction, children
first. They need the same proof as the parent: each child row's latest version
must be in its own history files, ``history/<child>/``, with the same
``row_id``, ``updated_at`` and ``row_hash``. A child row that fails the check
aborts the batch with nothing deleted in it, the parent rows included, and the
message points to ``foz history <child>``. A child row with ``deleted_at`` set
stays, like a parent's. The command locks the child tables as it locks the
parent's. ``--dry-run`` counts the child rows and how many are in history too.

After the parent rows, the same transactions-per-batch pass removes the orphans
of every child: live child rows whose join key has no live row in the parent
table, left by a parent pruned before the child followed it, written back by a
publish, or whose parent is now a tombstone. They need the same history proof
and the same refusal, and ``--dry-run`` counts them (``orphans``).
An orphan goes only when its parent is cold, or deleted, in the latest history
version and also in the parent's current gold file and committed staging
batches, by the test ``foz publish`` uses to skip a child (``load_cold_parents``);
a parent that is hot in the current release is expected back in Postgres.
One whose parent is hot, or has no history version, stays and is counted in
``orphans_kept``.

A publish after a prune brings back only changes: the lake still holds the
latest version of every pruned key, so an unchanged candidate is not a change,
a changed one keeps its ``row_id``, and a new cold key is never written to
Postgres. The same holds for a dataset pruned with a parent: a new row of a
cold parent stays out of Postgres, while a correction or deletion of a known
child row is written and leaves again as an orphan.
"""

import json
import os
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import date, datetime
from string import Template
from typing import Any, LiteralString
from uuid import UUID

import click
import duckdb
import pyarrow as pa
from botocore.exceptions import BotoCoreError, ClientError
from foz_common.clock import zone_of
from foz_common.errors import FozError
from foz_common.settings import Settings
from foz_datasets.registry import (
    DatasetRegistry,
    DatasetSpec,
    HotWindow,
    load_registry,
)
from foz_lake import LakeClient
from foz_lake.duckdb import connect as duckdb_connect
from foz_lake.duckdb import lake_url
from foz_lake.history import BatchStore, history_keys, history_latest
from psycopg import Connection, Error, sql

from foz_cli.history import HISTORY_STATE
from foz_cli.publish import (
    DELETED_AT,
    ROW_HASH,
    ROW_ID,
    UPDATED_AT,
    load_cold_parents,
)
from foz_cli.transform import PREFIX_VARIABLE, lake_prefix

DEFAULT_BATCH_SIZE = 5_000
HISTORY_VERSIONS = "foz_prune_history"
BATCH_ROWS = "foz_prune_rows"
LATEST_VIEW = "foz_prune_latest"
CURRENT_COLD = "foz_prune_cold_parents"
DEFAULT_TIMEZONE: str = Settings.model_fields["timezone"].default
_KEY_CASTS: dict[type, LiteralString] = {
    str: "text",
    int: "bigint",
    UUID: "uuid",
    date: "date",
}
_COLUMNS = (
    "select column_name from information_schema.columns "
    "where table_schema = %s and table_name = %s"
)


class PruneError(FozError):
    """Raised when a dataset cannot be pruned; the message says why."""


class NotInHistoryError(PruneError):
    """Raised when a cold row's latest version is not in history."""


class HistoryStateError(PruneError):
    """Raised when no backfill has recorded how far a dataset's history goes."""


@dataclass(frozen=True)
class ChildResult:
    """What one prune found and deleted in a dataset pruned with its parent."""

    dataset: str
    cold: int
    in_history: int
    deleted: int
    orphans: int = 0
    orphans_kept: int = 0


@dataclass(frozen=True)
class PruneResult:
    """What one prune found and deleted."""

    dataset: str
    dry_run: bool
    window_start: str | None
    cold: int
    in_history: int
    deleted: int
    children: tuple[ChildResult, ...] = field(default=())

    def log_record(self) -> dict[str, Any]:
        """Return the result as a JSON-ready dict."""
        return asdict(self)


@dataclass(frozen=True)
class PruneStores:
    """Where a prune reads and deletes.

    ``url`` turns a lake key into the URL DuckDB opens; ``root`` is the key
    prefix the lake objects live under ("" in production).
    """

    lake: BatchStore
    duck: duckdb.DuckDBPyConnection
    postgres: Connection[Any]
    url: Callable[[str], str]
    root: str = ""
    timezone: str = DEFAULT_TIMEZONE
    batch_size: int = DEFAULT_BATCH_SIZE


@dataclass(frozen=True)
class _Cold:
    key: tuple[Any, ...]
    row_id: int
    updated_at: Any
    row_hash: str | None
    parent: tuple[Any, ...] = ()


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _array_cast(value: object) -> LiteralString:
    cast = _KEY_CASTS.get(type(value))
    if cast is None:
        msg = f"cannot prune children by a key of type {type(value).__name__}"
        raise PruneError(msg)
    return cast


def _duck_cold(window: HotWindow, start: date) -> str:
    column = f"h.{_ident(window.column)}"
    hot = f"{column} >= date '{start.isoformat()}'"
    if window.null_is_hot:
        hot = f"({hot} or {column} is null)"
    return f"not coalesce({hot}, false)"


def _sql(template: str, **parts: str) -> str:
    return Template(template).substitute(parts)


class _Versions:
    """The latest history version of every key of one dataset."""

    def __init__(
        self,
        spec: DatasetSpec,
        stores: PruneStores,
        suffix: str,
        extra: Sequence[str] = (),
    ) -> None:
        self.spec = spec
        self.extra = list(extra)
        self.stores = stores
        self.key = list(spec.primary_key)
        self.view = f"{LATEST_VIEW}{suffix}"
        self.versions = f"{HISTORY_VERSIONS}{suffix}"
        self.batch = f"{BATCH_ROWS}{suffix}"
        self._files: tuple[str, ...] | None = None

    def load(self) -> bool:
        """Load the latest versions, again when the history files changed."""
        stores = self.stores
        duck = stores.duck
        keys = tuple(history_keys(stores.lake, self.spec.name, stores.root))
        if keys == self._files:
            return bool(keys)
        relation = history_latest(
            duck,
            [f"{stores.root}{key}" for key in keys],
            self.key,
            stores.url,
        )
        self._files = None
        if relation is None:
            duck.execute("drop table if exists " + self.versions)
        else:
            relation.create_view(self.view, replace=True)
            columns = ", ".join(
                _ident(c)
                for c in [
                    *self.key,
                    ROW_ID,
                    UPDATED_AT,
                    ROW_HASH,
                    DELETED_AT,
                    *self.extra,
                ]
            )
            duck.execute(
                _sql(
                    "create or replace temp table $table as select $columns from $view",
                    table=self.versions,
                    columns=columns,
                    view=self.view,
                )
            )
        self._files = keys
        return bool(keys)

    def unconfirmed(self, rows: Sequence[_Cold]) -> list[int]:
        """Return the row_ids of ``rows`` whose version history does not hold."""
        if not self.load():
            return [row.row_id for row in rows]
        duck = self.stores.duck
        names = [*self.key, ROW_ID, UPDATED_AT, ROW_HASH]
        tuples = [(*r.key, r.row_id, r.updated_at, r.row_hash) for r in rows]
        columns = list(zip(*tuples, strict=True))
        batch = pa.Table.from_arrays(
            [pa.array(values) for values in columns], names=names
        )
        duck.register(self.batch, batch)
        try:
            match = " and ".join(f"h.{_ident(c)} = b.{_ident(c)}" for c in self.key)
            found = duck.execute(
                _sql(
                    "select b.row_id from $batch b where not exists ("
                    "select 1 from $history h where $match "
                    "and h.row_id = b.row_id and h.updated_at = b.updated_at "
                    "and h.row_hash is not distinct from b.row_hash "
                    "and h.deleted_at is null) order by b.row_id",
                    batch=self.batch,
                    history=self.versions,
                    match=match,
                )
            ).fetchall()
        finally:
            duck.unregister(self.batch)
        return [int(row[0]) for row in found]


class _Child:
    """A dataset pruned with the one being pruned."""

    def __init__(self, spec: DatasetSpec, parent: DatasetSpec, stores: PruneStores):
        link = spec.pruned_with
        if link is None:
            msg = f"{spec.name} is not pruned with {parent.name}"
            raise PruneError(msg)
        self.spec = spec
        self.table = sql.Identifier(spec.schema_name, spec.table_name)
        self.key = list(spec.primary_key)
        self.join = list(link.columns)
        self.positions = [parent.primary_key.index(c) for c in self.join]
        self.versions = _Versions(spec, stores, f"_{spec.name}")
        self.parent_table = sql.Identifier(parent.schema_name, parent.table_name)
        self.cold = self.confirmed = self.deleted = self.orphans = self.kept = 0

    def result(self) -> ChildResult:
        return ChildResult(
            self.spec.name,
            self.cold,
            self.confirmed,
            self.deleted,
            self.orphans,
            self.kept,
        )


class Pruner:
    """Prunes one dataset; see the module docstring."""

    def __init__(
        self,
        spec: DatasetSpec,
        stores: PruneStores,
        children: Sequence[DatasetSpec] = (),
    ) -> None:
        """Prune ``spec`` and its ``children`` through ``stores``."""
        self.spec = spec
        self.stores = stores
        self.key = list(spec.primary_key)
        self.table = sql.Identifier(spec.schema_name, spec.table_name)
        window = spec.hot_window
        extra = [] if window is None else [window.column]
        self._versions = _Versions(spec, stores, "", extra)
        self._at: datetime | None = None
        self._current = False
        self._children = [_Child(child, spec, stores) for child in children]

    @property
    def postgres(self) -> Connection[Any]:
        """Return the Postgres connection."""
        return self.stores.postgres

    @property
    def duck(self) -> duckdb.DuckDBPyConnection:
        """Return the DuckDB connection."""
        return self.stores.duck

    def _check_table(self) -> None:
        self._check_columns(self.spec, self.spec.hot_window)
        for child in self._children:
            self._check_columns(child.spec, None)

    def _check_columns(self, spec: DatasetSpec, window: HotWindow | None) -> None:
        wanted = [*spec.primary_key, ROW_ID, UPDATED_AT, ROW_HASH, DELETED_AT]
        if window is not None:
            wanted.append(window.column)
        found = {
            str(row[0])
            for row in self.postgres.execute(
                _COLUMNS, (spec.schema_name, spec.table_name)
            ).fetchall()
        }
        if not found:
            msg = (
                f"table {spec.table} does not exist; build it with "
                "`foz transform` first"
            )
            raise PruneError(msg)
        lacking = [column for column in wanted if column not in found]
        if lacking:
            msg = f"table {spec.table} lacks the columns {lacking}"
            raise PruneError(msg)

    def _check_history_state(self) -> None:
        schema = self.spec.schema_name
        names = [self.spec.name, *(child.spec.name for child in self._children)]
        known: set[str] = set()
        if self.postgres.execute(_COLUMNS, (schema, HISTORY_STATE)).fetchone():
            query = sql.SQL("select dataset from {} where dataset = any(%s)").format(
                sql.Identifier(schema, HISTORY_STATE)
            )
            known = {str(row[0]) for row in self.postgres.execute(query, (names,))}
        lacking = [name for name in names if name not in known]
        if lacking:
            commands = " and ".join(f"`foz history {n} --backfill`" for n in lacking)
            msg = (
                f"no backfill has recorded how far the history of "
                f"{', '.join(lacking)} is complete; nothing was deleted; "
                f"run {commands}, then prune again"
            )
            raise HistoryStateError(msg)

    def _stamp(self) -> Any:
        row = self.postgres.execute("select now()").fetchone()
        if row is None:
            msg = "Postgres returned no now()"
            raise PruneError(msg)
        return row[0]

    def _lock(self) -> None:
        for table in [self.table, *(child.table for child in self._children)]:
            self.postgres.execute(
                sql.SQL("lock table {} in share row exclusive mode").format(table)
            )

    def _cold(self, window: HotWindow, start: date) -> sql.Composable:
        column = sql.Identifier(window.column)
        hot = sql.SQL("{column} >= {start}").format(
            column=column, start=sql.Literal(start)
        )
        if window.null_is_hot:
            hot = sql.SQL("({hot} or {column} is null)").format(hot=hot, column=column)
        return sql.SQL("not coalesce({hot}, false)").format(hot=hot)

    def _read(self, window: HotWindow, start: date, after: int | None) -> list[_Cold]:
        columns = sql.SQL(", ").join(
            sql.Identifier(c) for c in [*self.key, ROW_ID, UPDATED_AT, ROW_HASH]
        )
        query = sql.SQL(
            "select {columns} from {table} where {deleted} is null and {cold} "
            "and ({row_id} > %s or %s::bigint is null) order by {row_id} limit %s"
        ).format(
            columns=columns,
            table=self.table,
            deleted=sql.Identifier(DELETED_AT),
            cold=self._cold(window, start),
            row_id=sql.Identifier(ROW_ID),
        )
        rows = self.postgres.execute(
            query, (after, after, self.stores.batch_size)
        ).fetchall()
        width = len(self.key)
        return [
            _Cold(tuple(row[:width]), int(row[width]), row[width + 1], row[width + 2])
            for row in rows
        ]

    def _read_children(self, child: _Child, parents: Sequence[_Cold]) -> list[_Cold]:
        columns = sql.SQL(", ").join(
            sql.Identifier(c) for c in [*child.key, ROW_ID, UPDATED_AT, ROW_HASH]
        )
        arrays = [[parent.key[i] for parent in parents] for i in child.positions]
        casts: list[LiteralString] = [_array_cast(values[0]) for values in arrays]
        names = sql.SQL(", ").join(sql.Identifier(c) for c in child.join)
        matches = sql.SQL(" and ").join(
            sql.SQL("c.{column} = k.{column}").format(column=sql.Identifier(c))
            for c in child.join
        )
        query = sql.SQL(
            "select {columns} from {table} c where c.{deleted} is null and exists "
            "(select 1 from unnest({arrays}) as k({names}) where {matches}) "
            "order by c.{row_id}"
        ).format(
            columns=columns,
            table=child.table,
            deleted=sql.Identifier(DELETED_AT),
            arrays=sql.SQL(", ").join(
                sql.SQL("{}::{}[]").format(sql.Placeholder(), sql.SQL(cast))
                for cast in casts
            ),
            names=names,
            matches=matches,
            row_id=sql.Identifier(ROW_ID),
        )
        rows = self.postgres.execute(query, arrays).fetchall()
        width = len(child.key)
        return [
            _Cold(tuple(row[:width]), int(row[width]), row[width + 1], row[width + 2])
            for row in rows
        ]

    def _refuse(
        self,
        spec: DatasetSpec,
        missing: Sequence[int],
        total: int,
        deleted: int,
        what: str = "",
    ) -> None:
        name = spec.name
        if not what:
            what = "cold rows"
            if spec is not self.spec:
                what = f"rows pruned with {self.spec.name}"
        msg = (
            f"{len(missing)} of {total} {what} of a batch of {spec.table} "
            f"are not in history at their current version (first row_id "
            f"{missing[0]}); nothing was deleted in this batch ({deleted} rows "
            f"were deleted before it); "
            f"run `foz history {name}` to export committed publish batches, or "
            f"`foz history {name} --backfill` for rows that reached Postgres "
            "without one, then prune again"
        )
        raise NotInHistoryError(msg)

    def _delete(
        self,
        rows: Sequence[_Cold],
        table: sql.Identifier | None = None,
        spec: DatasetSpec | None = None,
    ) -> int:
        target = self.spec if spec is None else spec
        cursor = self.postgres.execute(
            sql.SQL("delete from {table} where {row_id} = any(%s)").format(
                table=self.table if table is None else table,
                row_id=sql.Identifier(ROW_ID),
            ),
            ([row.row_id for row in rows],),
        )
        if cursor.rowcount != len(rows):
            msg = (
                f"deleting {len(rows)} rows of {target.table} would remove "
                f"{cursor.rowcount}; row_id is not unique, so nothing was deleted"
            )
            raise PruneError(msg)
        return cursor.rowcount

    def _prune_children(
        self, parents: Sequence[_Cold], *, dry_run: bool, deleted: int
    ) -> list[tuple[_Child, list[_Cold]]]:
        found: list[tuple[_Child, list[_Cold]]] = []
        for child in self._children:
            rows = self._read_children(child, parents)
            if not rows:
                continue
            missing = child.versions.unconfirmed(rows)
            if missing and not dry_run:
                self._refuse(child.spec, missing, len(rows), deleted)
            child.cold += len(rows)
            child.confirmed += len(rows) - len(missing)
            found.append((child, rows))
        return found

    def _read_orphans(
        self, child: _Child, after: int | None, limit: int
    ) -> list[_Cold]:
        columns = sql.SQL(", ").join(
            sql.Identifier(c)
            for c in [*child.key, ROW_ID, UPDATED_AT, ROW_HASH, *child.join]
        )
        matches = sql.SQL(" and ").join(
            sql.SQL("p.{column} = c.{column}").format(column=sql.Identifier(c))
            for c in child.join
        )
        query = sql.SQL(
            "select {columns} from {table} c where c.{deleted} is null "
            "and not exists (select 1 from {parent} p where {matches} "
            "and p.{deleted} is null) "
            "and (c.{row_id} > %s or %s::bigint is null) "
            "order by c.{row_id} limit %s"
        ).format(
            columns=columns,
            table=child.table,
            deleted=sql.Identifier(DELETED_AT),
            parent=child.parent_table,
            matches=matches,
            row_id=sql.Identifier(ROW_ID),
        )
        rows = self.postgres.execute(query, (after, after, limit)).fetchall()
        width = len(child.key)
        return [
            _Cold(
                tuple(row[:width]),
                int(row[width]),
                row[width + 1],
                row[width + 2],
                tuple(row[width + 3 :]),
            )
            for row in rows
        ]

    def _cold_parents(
        self, child: _Child, rows: Sequence[_Cold], window: HotWindow, start: date
    ) -> set[int]:
        if not self._versions.load():
            return set()
        columns = list(zip(*(row.parent for row in rows), strict=True))
        batch = pa.Table.from_arrays(
            [pa.array(values) for values in [*columns, [r.row_id for r in rows]]],
            names=[*child.join, ROW_ID],
        )
        name = f"{BATCH_ROWS}_orphans"
        self.duck.register(name, batch)
        try:
            match = " and ".join(f"h.{_ident(c)} = b.{_ident(c)}" for c in child.join)
            found = self.duck.execute(
                _sql(
                    "select b.row_id from $batch b join $history h on $match "
                    "where h.deleted_at is not null or $cold",
                    batch=name,
                    history=self._versions.versions,
                    match=match,
                    cold=_duck_cold(window, start),
                )
            ).fetchall()
        finally:
            self.duck.unregister(name)
        cold = {int(row[0]) for row in found}
        return cold & self._cold_in_current(child, rows)

    def _cold_in_current(self, child: _Child, rows: Sequence[_Cold]) -> set[int]:
        if self._at is None:
            return set()
        if not self._current:
            load_cold_parents(
                self.stores, self.spec, self._at, self._versions.versions, CURRENT_COLD
            )
            self._current = True
        columns = list(zip(*(row.parent for row in rows), strict=True))
        batch = pa.Table.from_arrays(
            [pa.array(values) for values in [*columns, [r.row_id for r in rows]]],
            names=[*child.join, ROW_ID],
        )
        name = f"{BATCH_ROWS}_current"
        self.duck.register(name, batch)
        try:
            match = " and ".join(f"q.{_ident(c)} = b.{_ident(c)}" for c in child.join)
            found = self.duck.execute(
                _sql(
                    "select b.row_id from $batch b join $cold q on $match",
                    batch=name,
                    cold=CURRENT_COLD,
                    match=match,
                )
            ).fetchall()
        finally:
            self.duck.unregister(name)
        return {int(row[0]) for row in found}

    def _prune_orphans(
        self, window: HotWindow, start: date, *, dry_run: bool, deleted: int
    ) -> None:
        for child in self._children:
            after: int | None = None
            while True:
                with self.postgres.transaction():
                    self.postgres.execute("set local timezone to 'UTC'")
                    if not dry_run:
                        self._lock()
                    found = self._read_orphans(child, after, self.stores.batch_size)
                    if not found:
                        break
                    after = found[-1].row_id
                    cold = self._cold_parents(child, found, window, start)
                    rows = [row for row in found if row.row_id in cold]
                    child.kept += len(found) - len(rows)
                    if not rows:
                        continue
                    missing = child.versions.unconfirmed(rows)
                    if missing and not dry_run:
                        total = deleted + sum(c.deleted for c in self._children)
                        what = f"orphans of {self.spec.name}"
                        self._refuse(child.spec, missing, len(rows), total, what)
                    child.cold += len(rows)
                    child.orphans += len(rows)
                    child.confirmed += len(rows) - len(missing)
                    if not dry_run:
                        child.deleted += self._delete(rows, child.table, child.spec)

    def prune(self, *, dry_run: bool = False) -> PruneResult:
        """Delete the cold rows already in history, or only count them."""
        window = self.spec.hot_window
        name = self.spec.name
        if window is None:
            return PruneResult(name, dry_run, None, 0, 0, 0)
        self.duck.execute("set timezone = 'UTC'")
        start: date | None = None
        after: int | None = None
        cold = confirmed = deleted = 0
        while True:
            with self.postgres.transaction():
                self.postgres.execute("set local timezone to 'UTC'")
                if not dry_run:
                    self._lock()
                if start is None:
                    self._check_table()
                    self._check_history_state()
                    at = self._stamp()
                    self._at = at
                    start = window.window_start(at, zone_of(self.stores.timezone))
                rows = self._read(window, start, after)
                if not rows:
                    break
                missing = self._versions.unconfirmed(rows)
                if missing and not dry_run:
                    self._refuse(self.spec, missing, len(rows), deleted)
                found = self._prune_children(rows, dry_run=dry_run, deleted=deleted)
                cold += len(rows)
                confirmed += len(rows) - len(missing)
                if not dry_run:
                    for child, children in found:
                        child.deleted += self._delete(children, child.table, child.spec)
                    deleted += self._delete(rows)
                after = rows[-1].row_id
        self._prune_orphans(window, start, dry_run=dry_run, deleted=deleted)
        return PruneResult(
            name,
            dry_run,
            start.isoformat(),
            cold,
            confirmed,
            deleted,
            tuple(child.result() for child in self._children),
        )


DuckFactory = Callable[[Settings], duckdb.DuckDBPyConnection]
PostgresFactory = Callable[[], Connection[Any]]
LakeFactory = Callable[[Settings], BatchStore]


def lake_client(settings: Settings) -> BatchStore:
    """Return the lake client history files are read with."""
    return LakeClient.from_settings(settings)


@dataclass(frozen=True)
class PruneTools:
    """What ``foz prune`` opens: settings, the lake and DuckDB."""

    settings: Callable[[], Settings] = Settings.load
    lake: LakeFactory = lake_client
    duck: DuckFactory = duckdb_connect
    registry: Callable[[], DatasetRegistry] = load_registry


def _reason(error: BaseException) -> str:
    text = str(error).strip()
    return text.splitlines()[0] if text else type(error).__name__


def prune_command(
    connection_factory: PostgresFactory, tools: PruneTools | None = None
) -> click.Command:
    """Build ``foz prune`` over a Postgres connection factory and the tools."""
    used = tools or PruneTools()

    @click.command(name="prune")
    @click.argument("dataset")
    @click.option(
        "--dry-run",
        is_flag=True,
        help="Only count the cold rows and those in history; delete nothing.",
    )
    @click.option(
        "--batch-size",
        type=click.IntRange(min=1),
        default=DEFAULT_BATCH_SIZE,
        show_default=True,
        help="Rows deleted per Postgres transaction.",
    )
    def prune(dataset: str, batch_size: int, *, dry_run: bool) -> None:
        """Delete DATASET's Postgres rows older than the hot window.

        Use it only where `foz publish` alone feeds Postgres: a Postgres-target
        `foz transform` brings pruned rows back. Real deletion is the default,
        and a row goes only when its latest version is in the history store;
        run `foz history DATASET` and `foz history DATASET --backfill` first.
        FOZ_DBT_LAKE_PREFIX, the test-isolation knob of `foz transform`, is
        read here too.
        """
        registry = used.registry()
        try:
            spec = registry.get(dataset)
        except KeyError as error:
            names = ", ".join(registry.names())
            msg = f"unknown dataset {dataset!r}; choose from {names}"
            raise click.UsageError(msg) from error
        if spec.hot_window is None:
            click.echo(f"{dataset} has no hot_window; nothing to prune", err=True)
            result = PruneResult(dataset, dry_run, None, 0, 0, 0)
            click.echo(json.dumps(result.log_record()))
            return
        root = lake_prefix(os.environ.get(PREFIX_VARIABLE, ""))
        settings = used.settings()
        lake = used.lake(settings)
        try:
            duck = used.duck(settings)
        except duckdb.Error as error:
            msg = f"cannot open the lake: {_reason(error)}"
            raise click.ClickException(msg) from error
        with duck, connection_factory() as postgres:
            stores = PruneStores(
                lake=lake,
                duck=duck,
                postgres=postgres,
                url=lambda key: lake_url(settings, key),
                root=root,
                timezone=settings.timezone,
                batch_size=batch_size,
            )
            try:
                children = registry.children_of(spec.name)
                result = Pruner(spec, stores, children).prune(dry_run=dry_run)
            except (
                PruneError,
                Error,
                duckdb.Error,
                BotoCoreError,
                ClientError,
                ValueError,
            ) as error:
                msg = f"cannot prune {dataset}: {_reason(error)}"
                raise click.ClickException(msg) from error
        click.echo(json.dumps(result.log_record()))

    return prune
