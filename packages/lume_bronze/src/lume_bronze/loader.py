"""Loads the last complete run of a lake partition into its bronze table.

The loader knows nothing about any source. For each partition it reads the
manifest, takes ``last_complete`` (so a rerun in progress or a failed rerun
never hides good data), reads the stored records and replaces that partition's
rows in one transaction: ``DELETE`` of the ``partition_key`` plus a ``COPY``.
Loading twice therefore leaves the same rows.

Records that serialize to the same canonical JSON (sorted keys, no spaces)
within a partition are loaded once; ``payload_hash`` is the md5 of that text
and the number dropped is logged and returned. ``record_no`` is the 1-based
position of the record in the run, so gaps show where duplicates were dropped.

File datasets are turned into records by the ``parse`` callable the caller
supplies, which keeps this package free of the source contract.
"""

import gzip
import hashlib
import io
import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import IO, Any, Literal

import psycopg
from lume_common.logging import get_logger
from lume_common.types import Partition
from lume_ingest.manifest import Lake, Manifest, ManifestStore
from psycopg import Connection, sql

from lume_bronze.ddl import COLUMNS, ensure_table, table_identifier

LoadStatus = Literal["loaded", "skipped", "failed"]
Parser = Callable[[IO[bytes]], Iterator[dict[str, Any]]]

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
            "status": self.status,
        }
        if self.error is not None:
            record["error"] = self.error
        return record


@dataclass
class _Counts:
    kept: int = 0
    dropped: int = 0


def canonical_json(record: dict[str, Any]) -> str:
    """Return the JSON text stored as payload, stable for equal records."""
    return json.dumps(record, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def payload_hash(payload: str) -> str:
    """Return the md5 hex digest of a payload text."""
    return hashlib.md5(payload.encode(), usedforsecurity=False).hexdigest()


def _ndjson_records(data: bytes) -> Iterator[dict[str, Any]]:
    with gzip.GzipFile(fileobj=io.BytesIO(data), mode="rb") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def _records(
    lake: Lake, manifest: Manifest, files: tuple[str, ...], parse: Parser | None
) -> Iterator[dict[str, Any]]:
    if manifest.raw_format == "file" and parse is None:
        msg = f"{manifest.partition} is a file dataset and needs a parser"
        raise ValueError(msg)
    for key in files:
        data = lake.get_bytes(key)
        if parse is not None and manifest.raw_format == "file":
            yield from parse(io.BytesIO(data))
        else:
            yield from _ndjson_records(data)


class BronzeLoader:
    """Loads partitions from a lake into bronze tables of one database."""

    def __init__(self, lake: Lake, connection: Connection[Any]) -> None:
        """Read from ``lake`` and write through ``connection``."""
        self._lake = lake
        self._store = ManifestStore(lake)
        self._connection = connection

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
                logger.warning("%s has no complete run; skipped", partition)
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
        table = table_identifier(partition.source, partition.dataset)
        records = _records(self._lake, manifest, files, parse)
        ensure_table(self._connection, partition.source, partition.dataset)
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(
                sql.SQL("DELETE FROM {} WHERE partition_key = %s").format(table),
                (partition.key,),
            )
            counts = self._copy(cursor, table, partition, run.run_id, records)
        logger.info(
            "%s loaded run %s: %d records, %d duplicates dropped",
            partition,
            run.run_id,
            counts.kept,
            counts.dropped,
        )
        return LoadResult(partition, "loaded", run.run_id, counts.kept, counts.dropped)

    def _copy(
        self,
        cursor: psycopg.Cursor[Any],
        table: sql.Identifier,
        partition: Partition,
        run_id: str,
        records: Iterator[dict[str, Any]],
    ) -> _Counts:
        columns = sql.SQL(", ").join(sql.Identifier(name) for name in COLUMNS)
        statement = sql.SQL("COPY {} ({}) FROM STDIN").format(table, columns)
        counts = _Counts()
        seen: set[str] = set()
        with cursor.copy(statement) as copy:
            for number, record in enumerate(records, start=1):
                payload = canonical_json(record)
                digest = payload_hash(payload)
                if digest in seen:
                    counts.dropped += 1
                    continue
                seen.add(digest)
                copy.write_row((partition.key, run_id, number, payload, digest))
                counts.kept += 1
        return counts
