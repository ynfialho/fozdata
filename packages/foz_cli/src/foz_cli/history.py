"""``foz history <dataset>``: committed publish batches into the history store.

``foz publish`` writes every change batch to ``staging/<dataset>/<batch_id>``
and records its outcome. This command appends each committed batch that is
not in history yet to ``history/<dataset>/batch_month=YYYY-MM/<batch_id>.parquet``,
the same bytes under the key ``foz_lake.history`` reads. ``batch_month`` is
the month of the batch's ``updated_at`` in the configured timezone. A batch
carries the changed and deleted rows with ``row_id``, ``updated_at`` and
``deleted_at``, so history holds every published version.

The watermark is the set of batch ids already in history: a batch is exported
when its record says committed and no history file carries its id. Nothing
else is stored, so a second run with nothing new writes nothing, a run that
stopped halfway resumes where it stopped, and abandoned batches never leave
staging. A staging file without a record has an unknown outcome and is
reported as pending, not exported, until ``foz publish --resolve`` records it.

``--backfill`` catches the lake up with Postgres: it writes the Postgres gold
rows whose version is not in the lake as one history file with a new batch id,
typed like the gold candidates, and writes nothing when none is missing. It
is for rows that reached Postgres without a publish batch, such as those
written before the lake held batches or by the Postgres-target gold build, and
it may run any number of times. A version is ``(row_id, updated_at)``: every
change of a row, by publish or by the Postgres-target build, stamps a new
``updated_at``, and ``history_latest`` picks the latest version of a key by
``updated_at``. A version is in the lake when a history file or a committed
staging batch holds it; a committed batch not exported yet is left to the
normal export, so the backfill never writes a copy that could tie with an
exported version. The run refuses while a staging batch has no record.
Nothing in the lake is deleted or replaced.

A backfill that succeeds ends by storing how far history is complete, in
``_foz_history_state(dataset, complete_through)`` of the dataset's Postgres
schema. For every key, if its newest published or Postgres version has
``updated_at <= complete_through``, that version is in the history files. A key
changed after ``complete_through`` may be missing from history until its batch
is exported. A version overwritten before the first backfill may never be in the
lake. The value is the highest ``updated_at`` in history below every staging batch
that is neither exported nor abandoned, so a batch committed while the backfill
runs stays above it, also when the backfill copied some of its rows. The value
is stored on every run, with or without missing versions, and never goes back.
It is null while history has no version to vouch for, as for an empty dataset;
the row itself says that a backfill succeeded, which ``foz prune`` requires.

The value holds only where ``foz publish`` alone feeds Postgres, the condition
``foz prune`` has too: a Postgres-target ``foz transform`` that commits during or
after a backfill can add rows stamped at or below it. The row is per database and
assumes one lake. A backfill with ``FOZ_DBT_LAKE_PREFIX``, or against a replaced
bucket, on a database that also serves another lake leaves a value that does not
apply to that lake and never goes back: delete the row and backfill again.
"""

import json
import os
import tempfile
from collections.abc import Callable, Iterator, Sequence
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Context, Decimal
from pathlib import Path
from typing import IO, Any, Protocol, cast

import click
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError
from foz_common.clock import local_month, zone_of
from foz_common.errors import FozError
from foz_common.logging import get_logger
from foz_common.settings import Settings
from foz_datasets.registry import DatasetRegistry, DatasetSpec, load_registry
from foz_lake import KeyExistsError, KeyNotFoundError, LakeClient, gold_key
from foz_lake.duckdb import connect as duckdb_connect
from foz_lake.duckdb import lake_url
from foz_lake.history import (
    ABANDONED,
    COMMITTED,
    PARQUET_SUFFIX,
    batch_records,
    history_keys,
    history_prefix,
    staging_batches,
    staging_key,
    uncommitted_batches,
)
from psycopg import Connection, Error, sql

from foz_cli.publish import DELETED_AT, ROW_HASH, ROW_ID, UPDATED_AT
from foz_cli.transform import PREFIX_VARIABLE, lake_prefix, new_lake_id

CHUNK_BYTES = 8 * 1024 * 1024
FETCH_ROWS = 10_000
COMPRESSION = "zstd"
MAX_DECIMAL_PRECISION = 38
HISTORY_STATE = "_foz_history_state"
DEFAULT_TIMEZONE: str = Settings.model_fields["timezone"].default
_COLUMNS = (
    "select column_name from information_schema.columns "
    "where table_schema = %s and table_name = %s order by ordinal_position"
)
SYNC_TYPES = {
    ROW_ID: pa.int64(),
    UPDATED_AT: pa.timestamp("us", tz="UTC"),
    DELETED_AT: pa.timestamp("us", tz="UTC"),
}

logger = get_logger(__name__)


class HistoryError(FozError):
    """Raised when history cannot be written; the message says why."""


class HistoryLake(Protocol):
    """The lake operations the history export needs."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at a new key."""
        ...

    def put_stream(self, key: str, chunks: Iterator[bytes]) -> None:
        """Write the chunks at a new key."""
        ...

    def open_stream(self, key: str) -> IO[bytes]:
        """Return a reader over the content at key; close it after use."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, or raise KeyNotFoundError."""
        ...

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under prefix, in lexicographic order."""
        ...


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


@dataclass(frozen=True)
class HistoryStores:
    """Where a history export reads and writes.

    ``url`` turns a lake key into the URL DuckDB opens; ``root`` is the key
    prefix the lake objects live under ("" in production).
    """

    lake: HistoryLake
    duck: duckdb.DuckDBPyConnection
    url: Callable[[str], str]
    new_id: Callable[[], str] = new_lake_id
    clock: Callable[[], datetime] = utc_now
    root: str = ""
    timezone: str = DEFAULT_TIMEZONE


@dataclass(frozen=True)
class HistoryResult:
    """What one export wrote: the batch ids, their rows and the batches left.

    ``complete_through`` is the stored watermark after a backfill, in ISO 8601.
    """

    dataset: str
    exported: tuple[str, ...]
    rows: int
    pending: tuple[str, ...]
    backfill: bool
    complete_through: str | None = None

    def log_record(self) -> dict[str, Any]:
        """Return the result as a JSON-ready dict."""
        return asdict(self)


def history_key(dataset: str, month: str, batch_id: str) -> str:
    """Return the key of the history file of a batch in ``month`` (YYYY-MM)."""
    return f"{history_prefix(dataset)}batch_month={month}/{batch_id}{PARQUET_SUFFIX}"


def _chunks(stream: IO[bytes]) -> Iterator[bytes]:
    while chunk := stream.read(CHUNK_BYTES):
        yield chunk


def _text(value: object) -> str | None:
    return None if value is None else str(value)


def _rounded(kind: pa.DataType) -> Callable[[object], object]:
    step = Decimal(1).scaleb(-cast("Any", kind).scale)
    context = Context(prec=MAX_DECIMAL_PRECISION)

    def convert(value: object) -> object:
        if not isinstance(value, Decimal):
            return value
        if not value.is_finite():
            return None
        return value.quantize(step, rounding=ROUND_HALF_UP, context=context)

    return convert


def _cell(kind: pa.DataType) -> Callable[[object], object] | None:
    if pa.types.is_string(kind) or pa.types.is_large_string(kind):
        return _text
    if pa.types.is_decimal(kind):
        return _rounded(kind)
    return None


def _table(schema: pa.Schema, rows: Sequence[Sequence[object]]) -> pa.Table:
    columns = list(zip(*rows, strict=True)) if rows else [()] * len(schema.names)
    data: dict[str, list[object]] = {}
    for name, kind, values in zip(schema.names, schema.types, columns, strict=True):
        convert = _cell(kind)
        data[name] = list(values) if convert is None else [convert(v) for v in values]
    return pa.Table.from_pydict(data, schema=schema)


class HistoryExporter:
    """Appends one dataset's committed batches to history."""

    def __init__(self, spec: DatasetSpec, stores: HistoryStores) -> None:
        """Export ``spec`` through ``stores``."""
        self.spec = spec
        self.stores = stores

    def _exported(self) -> set[str]:
        stores = self.stores
        keys = history_keys(stores.lake, self.spec.name, stores.root)
        return {key.rsplit("/", 1)[-1].removesuffix(PARQUET_SUFFIX) for key in keys}

    def _month(self, stamp: datetime) -> str:
        return local_month(stamp, zone_of(self.stores.timezone))

    def _put(self, source: str, key: str) -> None:
        stores = self.stores
        with stores.lake.open_stream(f"{stores.root}{source}") as stream:
            stores.lake.put_stream(f"{stores.root}{key}", _chunks(stream))

    def _staged(self, batch_id: str) -> tuple[datetime, int]:
        stores = self.stores
        url = stores.url(f"{stores.root}{staging_key(self.spec.name, batch_id)}")
        row = stores.duck.execute(
            "select min(updated_at), count(*) from read_parquet(?)", [url]
        ).fetchone()
        if row is None or row[0] is None:
            msg = f"staging batch {batch_id} of {self.spec.name} has no updated_at"
            raise HistoryError(msg)
        return row[0], int(row[1])

    def export(self) -> HistoryResult:
        """Copy every committed batch that history lacks, oldest first."""
        stores = self.stores
        self.stores.duck.execute("set timezone = 'UTC'")
        records = batch_records(stores.lake, self.spec.name, stores.root)
        pending = uncommitted_batches(stores.lake, self.spec.name, records, stores.root)
        if pending:
            logger.warning(
                "staging batches %s of %s have no record yet and are not exported",
                ", ".join(pending),
                self.spec.name,
            )
        done = self._exported()
        todo = [
            record
            for record in records
            if record.status == COMMITTED and record.batch_id not in done
        ]
        exported: list[str] = []
        rows = 0
        for record in todo:
            stamp, count = self._staged(record.batch_id)
            if count != record.rows:
                msg = (
                    f"staging batch {record.batch_id} of {self.spec.name} holds "
                    f"{count} rows but its record says {record.rows}"
                )
                raise HistoryError(msg)
            key = history_key(self.spec.name, self._month(stamp), record.batch_id)
            self._put(staging_key(self.spec.name, record.batch_id), key)
            exported.append(record.batch_id)
            rows += count
        return HistoryResult(
            dataset=self.spec.name,
            exported=tuple(exported),
            rows=rows,
            pending=tuple(pending),
            backfill=False,
        )

    def _reference(self) -> pa.Schema:
        stores = self.stores
        try:
            key = gold_key(stores.lake, self.spec.name, stores.root)
        except KeyNotFoundError as error:
            msg = (
                f"{error}; run `foz transform --target lake` and `foz publish "
                f"{self.spec.name}` first, the backfill takes its column types "
                "from the gold candidates"
            )
            raise HistoryError(msg) from error
        known = (
            stores.duck.sql(
                "select * from read_parquet(?) limit 0", params=[stores.url(key)]
            )
            .to_arrow_table()
            .schema
        )
        return pa.schema(
            [
                *known,
                *(
                    pa.field(name, kind)
                    for name, kind in SYNC_TYPES.items()
                    if name not in known.names
                ),
            ]
        )

    def _schema(self, postgres: Connection[Any]) -> pa.Schema:
        found = postgres.execute(
            _COLUMNS, (self.spec.schema_name, self.spec.table_name)
        ).fetchall()
        if not found:
            msg = (
                f"table {self.spec.table} does not exist; build it with "
                "`foz transform` first"
            )
            raise HistoryError(msg)
        names = [str(row[0]) for row in found]
        lacking = [
            c
            for c in (*self.spec.primary_key, ROW_HASH, ROW_ID, UPDATED_AT, DELETED_AT)
            if c not in names
        ]
        if lacking:
            msg = f"table {self.spec.table} lacks the columns {lacking}"
            raise HistoryError(msg)
        reference = self._reference()
        unknown = [c for c in names if c not in reference.names]
        if unknown:
            msg = (
                f"table {self.spec.table} has columns the gold candidates of "
                f"{self.spec.name} lack: {unknown}"
            )
            raise HistoryError(msg)
        types = dict(zip(reference.names, reference.types, strict=True))
        return pa.schema([pa.field(name, types[name]) for name in names])

    def _load_versions(self) -> None:
        stores = self.stores
        records = batch_records(stores.lake, self.spec.name, stores.root)
        pending = uncommitted_batches(stores.lake, self.spec.name, records, stores.root)
        if pending:
            msg = (
                f"staging batches {', '.join(pending)} of {self.spec.name} have no "
                "record yet; run `foz publish "
                f"{self.spec.name} --resolve {pending[0]}` before a backfill"
            )
            raise HistoryError(msg)
        keys = history_keys(stores.lake, self.spec.name, stores.root)
        keys += [
            staging_key(self.spec.name, record.batch_id)
            for record in records
            if record.status == COMMITTED
        ]
        stores.duck.execute(
            "create or replace temp table foz_history_versions "
            "(row_id bigint, updated_at timestamptz)"
        )
        if keys:
            urls = sorted({stores.url(f"{stores.root}{key}") for key in keys})
            stores.duck.execute(
                "insert into foz_history_versions select row_id, updated_at "
                "from read_parquet(?, union_by_name = true)",
                [urls],
            )

    def backfill(self, postgres: Connection[Any]) -> HistoryResult:
        """Write the Postgres rows whose version is not in the lake as one file.

        See the module docstring. Writes no file when no version is missing,
        and stores the watermark last, so a failed run leaves it as it was.
        """
        stores = self.stores
        stores.duck.execute("set timezone = 'UTC'")
        schema = self._schema(postgres)
        self._load_versions()
        batch_id = stores.new_id()
        key = history_key(self.spec.name, self._month(stores.clock()), batch_id)
        with tempfile.TemporaryDirectory(prefix="foz-history-") as folder:
            table = Path(folder) / "table.parquet"
            missing = Path(folder) / "missing.parquet"
            query = sql.SQL("select {columns} from {table} order by {order}").format(
                columns=sql.SQL(", ").join(sql.Identifier(n) for n in schema.names),
                table=sql.Identifier(self.spec.schema_name, self.spec.table_name),
                order=sql.Identifier(ROW_ID),
            )
            with (
                pq.ParquetWriter(str(table), schema, compression=COMPRESSION) as writer,
                postgres.transaction(),
                postgres.cursor(name="foz_history") as cursor,
            ):
                cursor.execute(query)
                while chunk := cursor.fetchmany(FETCH_ROWS):
                    writer.write_table(_table(schema, chunk))
            row = stores.duck.execute(
                "copy (select * from read_parquet(?) p where not exists "
                "(select 1 from foz_history_versions v where v.row_id = p.row_id "
                "and v.updated_at = p.updated_at)) to ? "
                "(format parquet, compression zstd)",
                [str(table), str(missing)],
            ).fetchone()
            count = 0 if row is None else int(row[0])
            if count:
                with missing.open("rb") as stream:
                    stores.lake.put_stream(f"{stores.root}{key}", _chunks(stream))
        through = self._store_state(postgres, self._complete_through())
        return HistoryResult(
            dataset=self.spec.name,
            exported=(batch_id,) if count else (),
            rows=count,
            pending=(),
            backfill=True,
            complete_through=None if through is None else through.isoformat(),
        )

    def _complete_through(self) -> datetime | None:
        stores = self.stores
        name = self.spec.name
        keys = history_keys(stores.lake, name, stores.root)
        if not keys:
            return None
        done = {key.rsplit("/", 1)[-1].removesuffix(PARQUET_SUFFIX) for key in keys}
        staged = staging_batches(stores.lake, name, stores.root)
        done.update(
            record.batch_id
            for record in batch_records(stores.lake, name, stores.root)
            if record.status == ABANDONED
        )
        limit = min(
            (self._staged(batch_id)[0] for batch_id in staged if batch_id not in done),
            default=None,
        )
        row = stores.duck.execute(
            "select max(updated_at) from read_parquet($urls, union_by_name = true) "
            "where $before::timestamptz is null or updated_at < $before",
            {
                "urls": [stores.url(f"{stores.root}{key}") for key in keys],
                "before": limit,
            },
        ).fetchone()
        return None if row is None else row[0]

    def _store_state(
        self, postgres: Connection[Any], through: datetime | None
    ) -> datetime | None:
        table = sql.Identifier(self.spec.schema_name, HISTORY_STATE)
        with postgres.transaction():
            postgres.execute(
                sql.SQL(
                    "create table if not exists {} (dataset text primary key, "
                    "complete_through timestamptz)"
                ).format(table)
            )
            row = postgres.execute(
                sql.SQL(
                    "insert into {} as state (dataset, complete_through) "
                    "values (%s, %s) on conflict (dataset) do update set "
                    "complete_through = greatest(state.complete_through, "
                    "excluded.complete_through) returning complete_through"
                ).format(table),
                (self.spec.name, through),
            ).fetchone()
        return None if row is None else row[0]


DuckFactory = Callable[[Settings], duckdb.DuckDBPyConnection]
PostgresFactory = Callable[[], Connection[Any]]
LakeFactory = Callable[[Settings], HistoryLake]


def lake_client(settings: Settings) -> HistoryLake:
    """Return the lake client history files are written with."""
    return LakeClient.from_settings(settings)


@dataclass(frozen=True)
class HistoryTools:
    """What ``foz history`` opens: settings, the lake and DuckDB."""

    settings: Callable[[], Settings] = Settings.load
    lake: LakeFactory = lake_client
    duck: DuckFactory = duckdb_connect
    registry: Callable[[], DatasetRegistry] = load_registry
    new_id: Callable[[], str] = new_lake_id
    clock: Callable[[], datetime] = utc_now


def _reason(error: BaseException) -> str:
    text = str(error).strip()
    return text.splitlines()[0] if text else type(error).__name__


def history_command(
    connection_factory: PostgresFactory, tools: HistoryTools | None = None
) -> click.Command:
    """Build ``foz history`` over a Postgres connection factory and the tools."""
    used = tools or HistoryTools()

    @click.command(name="history")
    @click.argument("dataset")
    @click.option(
        "--backfill",
        is_flag=True,
        help="Catch the lake up with Postgres: write the rows whose version "
        "(row_id, updated_at) is in no history file or committed staging batch "
        "as one history file with the column types of the gold candidates, "
        "or nothing when none is missing. Run it after `foz transform "
        "--target lake`, and again whenever rows reach Postgres without a "
        "publish. It also records how far history is complete, which "
        "`foz prune` requires.",
    )
    def history(dataset: str, *, backfill: bool) -> None:
        """Append DATASET's committed publish batches to the history store.

        FOZ_DBT_LAKE_PREFIX, the test-isolation knob of `foz transform`, is
        read here too.
        """
        registry = used.registry().with_internal()
        try:
            spec = registry.get(dataset)
        except KeyError as error:
            names = ", ".join(registry.names())
            msg = f"unknown dataset {dataset!r}; choose from {names}"
            raise click.UsageError(msg) from error
        settings = used.settings()
        root = lake_prefix(os.environ.get(PREFIX_VARIABLE, ""))
        with used.duck(settings) as duck:
            stores = HistoryStores(
                lake=used.lake(settings),
                duck=duck,
                url=lambda key: lake_url(settings, key),
                new_id=used.new_id,
                clock=used.clock,
                root=root,
                timezone=settings.timezone,
            )
            exporter = HistoryExporter(spec, stores)
            with ExitStack() as stack:
                postgres = (
                    stack.enter_context(connection_factory()) if backfill else None
                )
                result = _write(exporter, postgres, dataset)
        click.echo(json.dumps(result.log_record()))

    return history


def _write(
    exporter: HistoryExporter, postgres: Connection[Any] | None, dataset: str
) -> HistoryResult:
    try:
        return exporter.export() if postgres is None else exporter.backfill(postgres)
    except (
        HistoryError,
        Error,
        duckdb.Error,
        BotoCoreError,
        ClientError,
        KeyExistsError,
        ValueError,
    ) as error:
        msg = f"cannot write history of {dataset}: {_reason(error)}"
        raise click.ClickException(msg) from error
