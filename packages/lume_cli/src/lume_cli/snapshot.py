"""``lume snapshot``: a dataset as Parquet files in the lake, full or delta.

``lume snapshot DATASET --full`` writes every row up to the watermark;
``--delta`` writes the rows changed since the newest snapshot of the dataset
(see :mod:`lume_api.core.exports` for the rules that make snapshot, deltas
and sync add up to the table). Files are zstd Parquet of at most
``--max-file-bytes`` (1 GiB) each, followed by ``_manifest.json``.

The writing here is shared with the export worker: rows come from a
server-side cursor in a read-only repeatable-read transaction, go to a
temporary file one batch at a time and up to the lake once the file is full,
so memory holds one batch whatever the dataset size.
"""

import asyncio
import contextlib
import gzip
import json
import tempfile
from collections.abc import Awaitable, Callable, Generator, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import IO, Any, Literal, Protocol, cast

import asyncpg
import click
import pyarrow as pa
import pyarrow.parquet as pq
from asyncpg.pool import PoolConnectionProxy
from lume_api.core.exports import (
    DEFAULT_ROOT,
    MANIFEST,
    SNAPSHOT_COMPRESSION,
    WATERMARK_SQL,
    FileEntry,
    RowRange,
    SnapshotKind,
    SnapshotManifest,
    SnapshotStore,
    latest_manifest,
    part_name,
    range_query,
    snapshot_folder,
)
from lume_api.core.query import Condition, encode_json, record_dict
from lume_api.settings import ApiSettings
from lume_common.settings import Settings
from lume_datasets.registry import (
    SYNC_COLUMNS,
    TOMBSTONE_COLUMN,
    DatasetRegistry,
    DatasetSpec,
    load_registry,
)
from lume_lake import LakeClient

GIB = 1 << 30
MAX_FILE_BYTES = GIB
BATCH_ROWS = 50_000
UPLOAD_CHUNK = 8 << 20
NDJSON_LEVEL = 6
MAX_DECIMAL_PRECISION = 38
DbConnection = asyncpg.Connection | PoolConnectionProxy
FileFormat = Literal["parquet", "ndjson"]
_COLUMNS = """
SELECT column_name, data_type, numeric_precision, numeric_scale, udt_name
FROM information_schema.columns WHERE table_schema = $1 AND table_name = $2
"""
_INTEGERS = {"smallint": pa.int32(), "integer": pa.int32(), "bigint": pa.int64()}
_SIMPLE = {
    **_INTEGERS,
    "real": pa.float32(),
    "double precision": pa.float64(),
    "boolean": pa.bool_(),
    "date": pa.date32(),
    "timestamp with time zone": pa.timestamp("us", tz="UTC"),
    "timestamp without time zone": pa.timestamp("us"),
    "bytea": pa.binary(),
}
_ELEMENTS = {
    "int2": "smallint",
    "int4": "integer",
    "int8": "bigint",
    "float4": "real",
    "float8": "double precision",
    "bool": "boolean",
    "date": "date",
    "timestamptz": "timestamp with time zone",
    "timestamp": "timestamp without time zone",
    "bytea": "bytea",
}


class SnapshotError(Exception):
    """Raised when a snapshot cannot be taken as asked."""


class FileLake(SnapshotStore, Protocol):
    """The lake operations writing snapshots and exports needs."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write ``data`` at a new key."""
        ...

    def put_stream(self, key: str, chunks: Sequence[bytes] | Iterator[bytes]) -> None:
        """Write the concatenated chunks at a new key."""
        ...


def arrow_type(
    data_type: str, precision: int | None, scale: int | None, udt_name: str = ""
) -> pa.DataType:
    """Return the Parquet column type of a Postgres column type.

    ``numeric`` with a declared precision is a decimal; without one its scale
    varies by row, so it is written as its exact decimal text, as the API
    writes it. An array is a list of its element type (``udt_name`` is the
    element's name with a leading underscore). Types without a match are text.
    """
    if data_type == "numeric":
        if precision is not None and precision <= MAX_DECIMAL_PRECISION:
            return pa.decimal128(precision, scale or 0)
        return pa.string()
    if data_type == "ARRAY":
        element = _ELEMENTS.get(udt_name.removeprefix("_"), "text")
        return pa.list_(arrow_type(element, None, None))
    return _SIMPLE.get(data_type, pa.string())


async def arrow_schema(connection: DbConnection, spec: DatasetSpec) -> pa.Schema:
    """Return the schema of a dataset's files: its fields, then the sync columns."""
    rows = await connection.fetch(_COLUMNS, spec.schema_name, spec.table_name)
    found = {
        str(row["column_name"]): arrow_type(
            str(row["data_type"]),
            row["numeric_precision"],
            row["numeric_scale"],
            str(row["udt_name"]),
        )
        for row in rows
    }
    names = (*spec.fields, *SYNC_COLUMNS)
    missing = [name for name in names if name not in found]
    if missing:
        msg = f"{spec.table} lacks the columns {missing}"
        raise SnapshotError(msg)
    return pa.schema([pa.field(name, found[name]) for name in names])


def _as_text(value: object) -> str | None:
    return None if value is None else str(value)


def _finite(value: object) -> object:
    if isinstance(value, Decimal) and not value.is_finite():
        return None
    return value


def _texts(value: object) -> object:
    if value is None:
        return None
    return [_as_text(item) for item in cast("Sequence[object]", value)]


def _converter(kind: pa.DataType) -> Callable[[object], object] | None:
    if pa.types.is_string(kind):
        return _as_text
    if pa.types.is_decimal(kind):
        return _finite
    if pa.types.is_list(kind) and pa.types.is_string(kind.value_type):
        return _texts
    return None


def record_batch(schema: pa.Schema, rows: Sequence[asyncpg.Record]) -> pa.Table:
    """Return rows, in schema column order, as an Arrow table of ``schema``.

    Values a column type cannot hold are made to fit: text columns get the
    text of any value, and a decimal NaN or infinity becomes null.
    """
    names = list(schema.names)
    columns = list(zip(*rows, strict=True)) if rows else [()] * len(names)
    data: dict[str, list[Any]] = {}
    for name, kind, values in zip(names, schema.types, columns, strict=True):
        convert = _converter(kind)
        data[name] = list(values) if convert is None else [convert(v) for v in values]
    return pa.Table.from_pydict(data, schema=schema)


class PartWriter(Protocol):
    """Writes batches of rows into one open file."""

    def write(self, rows: Sequence[asyncpg.Record]) -> None:
        """Append rows."""
        ...

    def close(self) -> None:
        """Finish the file; the sink stays open."""
        ...


class ParquetPart:
    """A zstd Parquet file, one row group per batch."""

    def __init__(self, sink: IO[bytes], schema: pa.Schema) -> None:
        self._schema = schema
        self._writer = pq.ParquetWriter(sink, schema, compression=SNAPSHOT_COMPRESSION)

    def write(self, rows: Sequence[asyncpg.Record]) -> None:
        """Append rows as a row group."""
        self._writer.write_table(record_batch(self._schema, rows))

    def close(self) -> None:
        """Write the Parquet footer."""
        self._writer.close()


class NdjsonPart:
    """A gzip NDJSON file, one row per line, as the sync route writes rows."""

    def __init__(self, sink: IO[bytes], spec: DatasetSpec) -> None:
        self._spec = spec
        self._gzip = gzip.GzipFile(fileobj=sink, mode="wb", compresslevel=NDJSON_LEVEL)

    def write(self, rows: Sequence[asyncpg.Record]) -> None:
        """Append rows as lines."""
        self._gzip.write(
            b"".join(
                encode_json(record_dict(self._spec, row, sync=True)) + b"\n"
                for row in rows
            )
        )

    def close(self) -> None:
        """Write the gzip trailer."""
        self._gzip.close()


@dataclass(frozen=True)
class Target:
    """Where and how a snapshot or export writes its files.

    ``folder`` returns the folder of the files from the watermark, which is
    known only once reading starts.
    """

    lake: FileLake
    folder: Callable[[datetime], str]
    file_format: FileFormat
    max_file_bytes: int = MAX_FILE_BYTES


def _chunks(source: IO[bytes]) -> Iterator[bytes]:
    while chunk := source.read(UPLOAD_CHUNK):
        yield chunk


@contextmanager
def _temporary_file() -> Generator[IO[bytes]]:
    with tempfile.TemporaryFile() as sink:
        yield sink


class _OpenPart:
    def __init__(self, open_part: Callable[[IO[bytes]], PartWriter]) -> None:
        self.stack = ExitStack()
        self.sink = self.stack.enter_context(_temporary_file())
        self.writer = open_part(self.sink)
        self.rows = 0


@dataclass
class Parts:
    """Rows split into files of at most ``max_file_bytes``, each uploaded when full.

    A file is closed after the batch that takes it to the limit, so a file
    exceeds the limit by at most one batch.
    """

    target: Target
    folder: str
    open_part: Callable[[IO[bytes]], PartWriter]
    entries: list[FileEntry] = field(default_factory=list[FileEntry])
    _current: _OpenPart | None = None

    def write(self, rows: Sequence[asyncpg.Record]) -> None:
        """Append rows, starting a new file when the current one is full."""
        if not rows:
            return
        if self._current is None:
            self._current = _OpenPart(self.open_part)
        self._current.writer.write(rows)
        self._current.rows += len(rows)
        if self._current.sink.tell() >= self.target.max_file_bytes:
            self._upload(self._current)

    def finish(self) -> tuple[FileEntry, ...]:
        """Upload the last file and return every file written."""
        if self._current is not None:
            self._upload(self._current)
        return tuple(self.entries)

    def discard(self) -> None:
        """Drop the file being written, after a failure.

        Files already uploaded stay: the lake never deletes. Nothing lists
        them, since only a manifest or a completed export names files.
        """
        current, self._current = self._current, None
        if current is not None:
            with current.stack, contextlib.suppress(Exception):
                current.writer.close()

    def _upload(self, part: _OpenPart) -> None:
        self._current = None
        with part.stack:
            part.writer.close()
            size = part.sink.tell()
            name = part_name(len(self.entries), self.target.file_format)
            part.sink.seek(0)
            self.target.lake.put_stream(self.folder + name, _chunks(part.sink))
        self.entries.append(FileEntry(name, part.rows, size))


@dataclass(frozen=True)
class Written:
    """What one pass over a row range wrote."""

    until: datetime
    rows: int
    tombstones: int
    files: tuple[FileEntry, ...]


@dataclass(frozen=True)
class Read:
    """What a pass reads: a dataset, its range and filters."""

    spec: DatasetSpec
    lag_seconds: float
    since: datetime | None = None
    live_only: bool = False
    conditions: Sequence[Condition] = ()
    batch_rows: int = BATCH_ROWS


def _part_opener(
    target: Target, spec: DatasetSpec, schema: pa.Schema
) -> Callable[[IO[bytes]], PartWriter]:
    if target.file_format == "parquet":
        return lambda sink: ParquetPart(sink, schema)
    return lambda sink: NdjsonPart(sink, spec)


async def _no_beat() -> None:
    return None


async def write_range(
    connection: DbConnection,
    read: Read,
    target: Target,
    beat: Callable[[], Awaitable[None]] = _no_beat,
) -> Written:
    """Write the rows of a range to the lake, in ``(updated_at, row_id)`` order.

    The watermark and the rows come from one read-only repeatable-read
    transaction, so the files are one consistent picture of the table.
    ``beat`` runs after every batch, to show the work is alive; an error it
    raises stops the writing.
    """
    spec = read.spec
    async with connection.transaction(isolation="repeatable_read", readonly=True):
        until = await connection.fetchval(WATERMARK_SQL, float(read.lag_seconds))
        if read.since is not None and until <= read.since:
            msg = (
                f"the watermark {until.isoformat()} is not after the last "
                f"snapshot {read.since.isoformat()}; wait for the sync lag"
            )
            raise SnapshotError(msg)
        schema = await arrow_schema(connection, spec)
        query = range_query(
            spec, RowRange(until, read.since, read.live_only), read.conditions
        )
        parts = Parts(target, target.folder(until), _part_opener(target, spec, schema))
        rows = tombstones = 0
        tombstone = len(spec.fields) + SYNC_COLUMNS.index(TOMBSTONE_COLUMN)
        try:
            cursor = await connection.cursor(query.sql, *query.args)
            while batch := await cursor.fetch(read.batch_rows):
                parts.write(batch)
                rows += len(batch)
                tombstones += sum(1 for row in batch if row[tombstone] is not None)
                await beat()
            files = parts.finish()
        except BaseException:
            parts.discard()
            raise
    return Written(until, rows, tombstones, files)


@dataclass(frozen=True)
class SnapshotRequest:
    """A snapshot to take."""

    spec: DatasetSpec
    kind: SnapshotKind
    lag_seconds: float
    root: str = DEFAULT_ROOT
    max_file_bytes: int = MAX_FILE_BYTES


async def take_snapshot(
    connection: DbConnection, lake: FileLake, request: SnapshotRequest
) -> SnapshotManifest:
    """Write one snapshot of a dataset and its manifest; return the manifest."""
    spec = request.spec
    if not spec.redistributable:
        msg = f"dataset {spec.name} is not redistributable; snapshots are refused"
        raise SnapshotError(msg)
    since = None
    if request.kind == "delta":
        last = latest_manifest(lake, request.root, spec.name)
        if last is None:
            msg = f"dataset {spec.name} has no snapshot yet; take a --full one first"
            raise SnapshotError(msg)
        since = last.snapshot_at
    target = Target(
        lake,
        lambda until: snapshot_folder(request.root, spec.name, until),
        "parquet",
        request.max_file_bytes,
    )
    written = await write_range(
        connection, Read(spec, request.lag_seconds, since), target
    )
    manifest = SnapshotManifest(
        dataset=spec.name,
        kind=request.kind,
        snapshot_at=written.until,
        since=since,
        row_count=written.rows,
        tombstone_count=written.tombstones,
        columns=(*spec.fields, *SYNC_COLUMNS),
        files=written.files,
        created_at=datetime.now(UTC),
    )
    lake.put_bytes(target.folder(written.until) + MANIFEST, manifest.to_json())
    return manifest


LakeFactory = Callable[[], FileLake]
RegistryLoader = Callable[[], DatasetRegistry]
ApiSettingsLoader = Callable[[], ApiSettings]


def lake_from_settings() -> FileLake:
    """Return the lake configured by LUME_LAKE_* settings."""
    return LakeClient.from_settings(Settings.load())


def spec_of(registry: DatasetRegistry, dataset: str) -> DatasetSpec:
    """Return a registry dataset, or raise a usage error naming the known ones."""
    try:
        return registry.get(dataset)
    except KeyError as error:
        known = ", ".join(registry.names())
        msg = f"unknown dataset {dataset!r}; known: {known}"
        raise click.UsageError(msg) from error


async def run_snapshot(
    dsn: str, lake: FileLake, request: SnapshotRequest
) -> SnapshotManifest:
    """Connect to the database and take one snapshot."""
    connection = await asyncpg.connect(dsn)
    try:
        return await take_snapshot(connection, lake, request)
    finally:
        await connection.close()


@dataclass(frozen=True)
class Stores:
    """Where the snapshot and export commands get their connections from."""

    dsn: Callable[[], str]
    lake: LakeFactory = lake_from_settings
    registry: RegistryLoader = load_registry
    api: ApiSettingsLoader = ApiSettings.load


def snapshot_command(stores: Stores) -> click.Command:
    """Return the ``lume snapshot`` command."""

    @click.command(name="snapshot")
    @click.argument("dataset")
    @click.option("--full", "kind", flag_value="full", help="Every row.")
    @click.option(
        "--delta", "kind", flag_value="delta", help="Rows since the last snapshot."
    )
    @click.option(
        "--max-file-bytes",
        type=click.IntRange(min=1),
        default=MAX_FILE_BYTES,
        show_default=True,
        help="Start a new file once one reaches this size.",
    )
    def snapshot(dataset: str, kind: str | None, max_file_bytes: int) -> None:
        """Write DATASET to the lake as zstd Parquet files and a manifest."""
        if kind is None:
            msg = "pass --full or --delta"
            raise click.UsageError(msg)
        spec = spec_of(stores.registry(), dataset)
        api = stores.api()
        request = SnapshotRequest(
            spec,
            cast("SnapshotKind", kind),
            api.sync_lag_seconds,
            api.exports_root,
            max_file_bytes,
        )
        try:
            manifest = asyncio.run(run_snapshot(stores.dsn(), stores.lake(), request))
        except SnapshotError as error:
            raise click.ClickException(str(error)) from error
        summary = {
            "dataset": manifest.dataset,
            "kind": manifest.kind,
            "snapshot_at": manifest.snapshot_at.isoformat(),
            "since": manifest.since.isoformat() if manifest.since else None,
            "row_count": manifest.row_count,
            "tombstone_count": manifest.tombstone_count,
            "files": len(manifest.files),
        }
        print(json.dumps(summary), flush=True)

    return snapshot
