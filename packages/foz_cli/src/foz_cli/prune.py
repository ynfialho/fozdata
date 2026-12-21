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

``--dry-run`` reads the same rows without the lock and deletes nothing: it
counts the cold rows and how many of them are in history.

Run it only for a dataset whose Postgres gold is fed by ``foz publish`` alone:
a Postgres-target ``foz transform`` after a prune re-inserts the pruned rows
with new row_ids.

After a row is pruned, a later upstream deletion or correction of it reaches
history but not Postgres, so sync clients that already hold the row never
receive it. Rows of datasets without a hot_window that reference a pruned
row, such as procurement_items, stay in Postgres.

A publish after a prune brings nothing back: the lake still holds the latest
version of every pruned key, so an unchanged candidate is not a change, a
changed one keeps its ``row_id``, and a cold row is written to Postgres only
when its key is already there.
"""

import json
import os
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from datetime import date
from string import Template
from typing import Any

import click
import duckdb
import pyarrow as pa
from botocore.exceptions import BotoCoreError, ClientError
from foz_common.settings import Settings
from foz_datasets.registry import (
    DatasetRegistry,
    DatasetSpec,
    HotWindow,
    load_registry,
)
from foz_lake import LakeClient
from foz_lake.duckdb import LakeConnectionError, lake_url
from foz_lake.duckdb import connect as duckdb_connect
from foz_lake.history import BatchStore, history_keys, history_latest
from psycopg import Connection, Error, OperationalError, sql

from foz_cli.publish import (
    DELETED_AT,
    ROW_HASH,
    ROW_ID,
    UPDATED_AT,
    local_date,
)
from foz_cli.transform import PREFIX_VARIABLE, lake_prefix

DEFAULT_BATCH_SIZE = 5_000
HISTORY_VERSIONS = "foz_prune_history"
BATCH_ROWS = "foz_prune_rows"
DEFAULT_TIMEZONE: str = Settings.model_fields["timezone"].default
_COLUMNS = (
    "select column_name from information_schema.columns "
    "where table_schema = %s and table_name = %s"
)


class PruneError(Exception):
    """Raised when a dataset cannot be pruned; the message says why."""


class NotInHistoryError(PruneError):
    """Raised when a cold row's latest version is not in history."""


@dataclass(frozen=True)
class PruneResult:
    """What one prune found and deleted."""

    dataset: str
    dry_run: bool
    window_start: str | None
    cold: int
    in_history: int
    deleted: int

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


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sql(template: str, **parts: str) -> str:
    return Template(template).substitute(parts)


class Pruner:
    """Prunes one dataset; see the module docstring."""

    def __init__(self, spec: DatasetSpec, stores: PruneStores) -> None:
        """Prune ``spec`` through ``stores``."""
        self.spec = spec
        self.stores = stores
        self.key = list(spec.primary_key)
        self.table = sql.Identifier(spec.schema_name, spec.table_name)
        self._history_files: tuple[str, ...] | None = None

    @property
    def postgres(self) -> Connection[Any]:
        """Return the Postgres connection."""
        return self.stores.postgres

    @property
    def duck(self) -> duckdb.DuckDBPyConnection:
        """Return the DuckDB connection."""
        return self.stores.duck

    def _check_table(self) -> None:
        window = self.spec.hot_window
        wanted = [*self.key, ROW_ID, UPDATED_AT, ROW_HASH, DELETED_AT]
        if window is not None:
            wanted.append(window.column)
        found = {
            str(row[0])
            for row in self.postgres.execute(
                _COLUMNS, (self.spec.schema_name, self.spec.table_name)
            ).fetchall()
        }
        if not found:
            msg = (
                f"table {self.spec.table} does not exist; build it with "
                "`foz transform` first"
            )
            raise PruneError(msg)
        lacking = [column for column in wanted if column not in found]
        if lacking:
            msg = f"table {self.spec.table} lacks the columns {lacking}"
            raise PruneError(msg)

    def _stamp(self) -> Any:
        row = self.postgres.execute("select now()").fetchone()
        if row is None:
            msg = "Postgres returned no now()"
            raise PruneError(msg)
        return row[0]

    def _lock(self) -> None:
        self.postgres.execute(
            sql.SQL("lock table {} in share row exclusive mode").format(self.table)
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

    def _history(self) -> bool:
        stores = self.stores
        keys = tuple(history_keys(stores.lake, self.spec.name, stores.root))
        if keys == self._history_files:
            return bool(keys)
        relation = history_latest(
            self.duck,
            [f"{stores.root}{key}" for key in keys],
            self.key,
            stores.url,
        )
        self._history_files = None
        if relation is None:
            self.duck.execute("drop table if exists " + HISTORY_VERSIONS)
        else:
            relation.create_view("foz_prune_latest", replace=True)
            columns = ", ".join(
                _ident(c) for c in [*self.key, ROW_ID, UPDATED_AT, ROW_HASH, DELETED_AT]
            )
            self.duck.execute(
                _sql(
                    "create or replace temp table $table as "
                    "select $columns from foz_prune_latest",
                    table=HISTORY_VERSIONS,
                    columns=columns,
                )
            )
        self._history_files = keys
        return bool(keys)

    def _unconfirmed(self, rows: Sequence[_Cold]) -> list[int]:
        if not self._history():
            return [row.row_id for row in rows]
        names = [*self.key, ROW_ID, UPDATED_AT, ROW_HASH]
        tuples = [(*r.key, r.row_id, r.updated_at, r.row_hash) for r in rows]
        columns = list(zip(*tuples, strict=True))
        batch = pa.Table.from_arrays(
            [pa.array(values) for values in columns], names=names
        )
        self.duck.register(BATCH_ROWS, batch)
        try:
            match = " and ".join(f"h.{_ident(c)} = b.{_ident(c)}" for c in self.key)
            found = self.duck.execute(
                _sql(
                    "select b.row_id from $batch b where not exists ("
                    "select 1 from $history h where $match "
                    "and h.row_id = b.row_id and h.updated_at = b.updated_at "
                    "and h.row_hash is not distinct from b.row_hash "
                    "and h.deleted_at is null) order by b.row_id",
                    batch=BATCH_ROWS,
                    history=HISTORY_VERSIONS,
                    match=match,
                )
            ).fetchall()
        finally:
            self.duck.unregister(BATCH_ROWS)
        return [int(row[0]) for row in found]

    def _refuse(self, missing: Sequence[int], total: int, deleted: int) -> None:
        name = self.spec.name
        msg = (
            f"{len(missing)} of {total} cold rows of a batch of {self.spec.table} "
            f"are not in history at their current version (first row_id "
            f"{missing[0]}); nothing was deleted in this batch ({deleted} rows "
            f"were deleted before it); "
            f"run `foz history {name}` to export committed publish batches, or "
            f"`foz history {name} --backfill` for rows that reached Postgres "
            "without one, then prune again"
        )
        raise NotInHistoryError(msg)

    def _delete(self, rows: Sequence[_Cold]) -> int:
        cursor = self.postgres.execute(
            sql.SQL("delete from {table} where {row_id} = any(%s)").format(
                table=self.table, row_id=sql.Identifier(ROW_ID)
            ),
            ([row.row_id for row in rows],),
        )
        if cursor.rowcount != len(rows):
            msg = (
                f"deleting {len(rows)} rows of {self.spec.table} would remove "
                f"{cursor.rowcount}; row_id is not unique, so nothing was deleted"
            )
            raise PruneError(msg)
        return cursor.rowcount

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
                    start = window.window_start(
                        local_date(self._stamp(), self.stores.timezone)
                    )
                rows = self._read(window, start, after)
                if not rows:
                    break
                missing = self._unconfirmed(rows)
                if missing and not dry_run:
                    self._refuse(missing, len(rows), deleted)
                cold += len(rows)
                confirmed += len(rows) - len(missing)
                if not dry_run:
                    deleted += self._delete(rows)
                after = rows[-1].row_id
        return PruneResult(name, dry_run, start.isoformat(), cold, confirmed, deleted)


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
        run `foz history DATASET` first.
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
        try:
            settings = used.settings()
            lake = used.lake(settings)
            duck = used.duck(settings)
        except (LakeConnectionError, ValueError, duckdb.Error) as error:
            msg = f"cannot open the lake: {_reason(error)}"
            raise click.ClickException(msg) from error
        try:
            postgres = connection_factory()
        except OperationalError as error:
            duck.close()
            msg = f"cannot connect to Postgres: {_reason(error)}"
            raise click.ClickException(msg) from error
        with postgres, duck:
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
                result = Pruner(spec, stores).prune(dry_run=dry_run)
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
