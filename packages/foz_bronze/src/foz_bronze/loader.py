"""Loads the last complete run of a lake partition into its bronze table.

The loader knows nothing about any source. For each partition it reads the
manifest at the dataset's ``schema_version``, takes ``last_complete`` (so a
rerun in progress or a failed rerun never hides good data), reads the stored
records and replaces that partition's rows in one transaction under an
advisory lock on (table, partition_key): ``DELETE`` of the ``partition_key``
whatever its schema version, then rows staged with ``COPY`` into a temporary
table and inserted with duplicates removed. Loading twice, or two loads at
once, therefore leave the same rows. A range load replaces only the
partitions it loads; rows of other partitions are never touched.

Records are made JSON-safe before they are stored. ``\\u0000`` is removed from
strings and keys (``jsonb`` rejects it), NaN and infinite floats become null,
dates and datetimes become ISO strings, Decimal and UUID become strings, and
any other type fails the partition naming the type. The counts of cleaned
values are logged and returned.

Records that serialize to the same canonical JSON (sorted keys, no spaces)
within a partition are loaded once, keeping the first; ``payload_hash`` is the
md5 of that text and the number dropped is logged and returned. ``record_no``
is the 1-based position of the record in the run, so gaps show where
duplicates were dropped.

When the loader has a ``BronzeParquet`` store, the same rows are also staged
in DuckDB. Before the Postgres transaction commits, the deduplicated counts
are compared (a mismatch rolls back and uploads nothing), then the run's own
Parquet file is uploaded (see ``foz_bronze.parquet``); a failed upload rolls
the partition back and leaves no file. Nothing is ever deleted from the lake:
earlier runs' files stay, and if the commit fails after the upload the new
file stays too, as a complete newer snapshot, with a warning logged.

File datasets are turned into records by the ``parse`` callable the caller
supplies, which keeps this package free of the source contract. Every file is
streamed from the lake (``read_files``), never read whole into memory.
"""

import hashlib
import json
import math
from collections.abc import Callable, Iterator
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any, Literal, cast
from uuid import UUID

import psycopg
from foz_common.logging import get_logger
from foz_common.types import Partition
from foz_ingest.manifest import Lake, Manifest, ManifestStore, Parser, read_files
from psycopg import Connection, sql

from foz_bronze.ddl import COLUMNS, ensure_table, table_identifier, table_name
from foz_bronze.parquet import BronzeParquet, PartitionWriter

LoadStatus = Literal["loaded", "skipped", "failed"]

logger = get_logger(__name__)


def connect(database_url: str) -> Connection[Any]:
    """Open an autocommit connection to the Postgres at ``database_url``."""
    return psycopg.connect(database_url, autocommit=True)


@dataclass(frozen=True)
class LoadResult:
    """Outcome of loading one partition."""

    partition: Partition
    status: LoadStatus
    run_id: str | None = None
    records: int = 0
    dropped: int = 0
    nul_removed: int = 0
    non_finite: int = 0
    error: str | None = None

    def log_record(self) -> dict[str, Any]:
        """Return the structured log line for this partition."""
        record: dict[str, Any] = {
            "source": self.partition.source,
            "dataset": self.partition.dataset,
            "partition": self.partition.key,
            "run_id": self.run_id,
            "records": self.records,
            "dropped_duplicates": self.dropped,
            "nul_removed": self.nul_removed,
            "non_finite_to_null": self.non_finite,
            "status": self.status,
        }
        if self.error is not None:
            record["error"] = self.error
        return record


@dataclass
class _Counts:
    staged: int = 0
    kept: int = 0
    dropped: int = 0
    nul_removed: int = 0
    non_finite: int = 0


NUL = "\x00"
STAGE = sql.Identifier("bronze_stage")


def _clean_text(text: str, counts: _Counts) -> str:
    if NUL in text:
        counts.nul_removed += text.count(NUL)
        return text.replace(NUL, "")
    return text


def _clean_scalar(value: Any, counts: _Counts) -> Any:
    if value is None or isinstance(value, bool | int):
        return value
    if isinstance(value, str):
        return _clean_text(value, counts)
    if isinstance(value, float):
        if math.isfinite(value):
            return value
        counts.non_finite += 1
        return None
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal | UUID):
        return _clean_text(str(value), counts)
    msg = f"cannot store a value of type {type(value).__name__} as JSON"
    raise TypeError(msg)


def _clean(value: Any, counts: _Counts) -> Any:
    if isinstance(value, dict):
        mapping = cast("dict[Any, Any]", value)
        return {
            _clean_key(key, counts): _clean(item, counts)
            for key, item in mapping.items()
        }
    if isinstance(value, list | tuple):
        sequence = cast("list[Any]", value)
        return [_clean(item, counts) for item in sequence]
    return _clean_scalar(value, counts)


def _clean_key(key: Any, counts: _Counts) -> str:
    if not isinstance(key, str):
        msg = f"cannot use a key of type {type(key).__name__} in a JSON object"
        raise TypeError(msg)
    return _clean_text(key, counts)


def canonical_json(record: dict[str, Any], counts: _Counts | None = None) -> str:
    """Return the JSON text stored as payload, stable for equal records.

    Raises TypeError for values that have no defined JSON form.
    """
    tally = counts or _Counts()
    return json.dumps(
        _clean(record, tally),
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )


def payload_hash(payload: str) -> str:
    """Return the md5 hex digest of a payload text."""
    return hashlib.md5(payload.encode(), usedforsecurity=False).hexdigest()


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


def _require_same(postgres: int, parquet: int) -> None:
    if postgres != parquet:
        msg = f"Parquet got {parquet} rows but Postgres got {postgres}"
        raise RuntimeError(msg)


def _records(
    lake: Lake, manifest: Manifest, files: tuple[str, ...], parse: Parser | None
) -> Iterator[dict[str, Any]]:
    if manifest.raw_format == "file" and parse is None:
        msg = f"{manifest.partition} is a file dataset and needs a parser"
        raise ValueError(msg)
    return read_files(lake, files, manifest.raw_format, parse)


class BronzeLoader:
    """Loads partitions from a lake into bronze tables of one database."""

    def __init__(
        self,
        lake: Lake,
        connection: Connection[Any],
        parquet: BronzeParquet | None = None,
        now: Callable[[], datetime] = utc_now,
    ) -> None:
        """Read from ``lake`` and write through ``connection``.

        With ``parquet``, every loaded partition is also written to its bronze
        Parquet file, stamped with ``now()`` as ``loaded_at``.
        """
        self._lake = lake
        self._store = ManifestStore(lake)
        self._connection = connection
        self._parquet = parquet
        self._now = now

    def load_partition(
        self, partition: Partition, schema_version: int, parse: Parser | None = None
    ) -> LoadResult:
        """Load the last complete run of ``partition``, replacing its rows.

        Skips with a warning when the partition has no complete run. Any other
        error rolls the partition back and is reported as a failed result.
        """
        try:
            manifest = self._store.latest(partition, schema_version)
            if manifest is None or manifest.last_complete is None:
                logger.warning(
                    "%s has no complete run at schema_version %d; skipped",
                    partition,
                    schema_version,
                )
                return LoadResult(partition, "skipped")
            return self._load(manifest, manifest.last_complete.files, parse)
        except Exception as error:
            logger.exception("%s failed to load", partition)
            return LoadResult(
                partition, "failed", error=f"{type(error).__name__}: {error}"
            )

    def _load(
        self, manifest: Manifest, files: tuple[str, ...], parse: Parser | None
    ) -> LoadResult:
        partition = manifest.partition
        run = manifest.last_complete
        if run is None:
            msg = "manifest has no complete run"
            raise ValueError(msg)
        records = _records(self._lake, manifest, files, parse)
        ensure_table(self._connection, partition.source, partition.dataset)
        writer = (
            nullcontext(None)
            if self._parquet is None
            else self._parquet.writer(partition, run.run_id, self._now())
        )
        with writer as parquet:
            try:
                counts = self._replace(manifest, run.run_id, records, parquet)
            except Exception:
                if parquet is not None and parquet.uploaded:
                    logger.warning(
                        "%s: Postgres did not commit run %s after its Parquet file "
                        "was uploaded; the file stays as a newer snapshot",
                        partition,
                        run.run_id,
                    )
                raise
        logger.info(
            "%s loaded run %s: %d records, %d duplicates dropped, "
            "%d NUL characters removed, %d non-finite numbers set to null",
            partition,
            run.run_id,
            counts.kept,
            counts.dropped,
            counts.nul_removed,
            counts.non_finite,
        )
        return LoadResult(
            partition,
            "loaded",
            run.run_id,
            counts.kept,
            counts.dropped,
            counts.nul_removed,
            counts.non_finite,
        )

    def _replace(
        self,
        manifest: Manifest,
        run_id: str,
        records: Iterator[dict[str, Any]],
        parquet: PartitionWriter | None,
    ) -> _Counts:
        partition = manifest.partition
        table = table_identifier(partition.source, partition.dataset)
        lock = table_name(partition.source, partition.dataset)
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))",
                (lock, partition.key),
            )
            cursor.execute(
                sql.SQL("DELETE FROM {} WHERE partition_key = %s").format(table),
                (partition.key,),
            )
            counts = self._stage(cursor, records, parquet)
            counts.kept = self._insert(
                cursor, table, partition, run_id, manifest.schema_version
            )
            counts.dropped = counts.staged - counts.kept
            if parquet is not None:
                _require_same(counts.kept, parquet.count())
                _require_same(counts.kept, parquet.write())
        return counts

    def _stage(
        self,
        cursor: psycopg.Cursor[Any],
        records: Iterator[dict[str, Any]],
        parquet: PartitionWriter | None,
    ) -> _Counts:
        cursor.execute(
            sql.SQL(
                "CREATE TEMPORARY TABLE {} (record_no integer, payload text, "
                "payload_hash text) ON COMMIT DROP"
            ).format(STAGE)
        )
        counts = _Counts()
        statement = sql.SQL(
            "COPY {} (record_no, payload, payload_hash) FROM STDIN"
        ).format(STAGE)
        with cursor.copy(statement) as copy:
            for number, record in enumerate(records, start=1):
                payload = canonical_json(record, counts)
                digest = payload_hash(payload)
                copy.write_row((number, payload, digest))
                if parquet is not None:
                    parquet.add(number, payload, digest)
                counts.staged += 1
        return counts

    def _insert(
        self,
        cursor: psycopg.Cursor[Any],
        table: sql.Identifier,
        partition: Partition,
        run_id: str,
        schema_version: int,
    ) -> int:
        columns = sql.SQL(", ").join(sql.Identifier(name) for name in COLUMNS)
        cursor.execute(
            sql.SQL(
                "INSERT INTO {} ({}) SELECT %s, %s, %s, record_no, "
                "payload::jsonb, payload_hash FROM (SELECT DISTINCT ON "
                "(payload_hash) record_no, payload, payload_hash FROM {} "
                "ORDER BY payload_hash, record_no) AS unique_records"
            ).format(table, columns, STAGE),
            (partition.key, run_id, schema_version),
        )
        return cursor.rowcount
