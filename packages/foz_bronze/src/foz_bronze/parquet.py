"""Bronze Parquet files on the lake bucket, one per loaded partition run.

Every complete partition is written to
``bronze/<source>/<dataset>/<partition_key>/<run_id>.parquet`` under the
bucket root, with the columns ``partition_key``, ``run_id``, ``loaded_at``,
``record_no``, ``payload`` (the canonical JSON text) and ``payload_hash``.
Files are zstd-compressed with row groups of 122880 rows.

Rows are staged in a DuckDB temporary table, which spills to the configured
temp directory, and written with duplicates removed by ``payload_hash`` (the
lowest ``record_no`` is kept), ordered by ``record_no``. Every value, the file
URL included, is bound as a query parameter.

The lake never deletes. Each run gets its own file and superseded runs stay
in the bucket: readers take the latest run_id of a partition (run_ids are
ULIDs, which sort by time). ``count`` gives the rows the file will hold, so
the caller can compare them with Postgres before anything is uploaded; a
failed upload leaves no object. An object is never overwritten: when the
run's file already exists (checked on the bucket, not through DuckDB's cache)
the upload is skipped, since one run always holds the same raw data. Source,
dataset, partition key and run_id are checked to be plain path segments
before any lake call.
"""

from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from types import TracebackType
from typing import Protocol, Self

import duckdb
import pyarrow as pa
from foz_common.settings import Settings
from foz_common.types import Partition
from foz_lake import LakeClient
from foz_lake.duckdb import connect, lake_url

BRONZE_PREFIX = "bronze"
PARQUET_SUFFIX = ".parquet"
BATCH_ROWS = 10_000
STAGE_SCHEMA = pa.schema(
    [
        ("record_no", pa.int32()),
        ("payload", pa.string()),
        ("payload_hash", pa.string()),
    ]
)


class Keys(Protocol):
    """Answers whether a bucket key exists, as ``foz_lake.LakeClient`` does."""

    def exists(self, key: str) -> bool:
        """Return whether ``key`` exists."""
        ...


def check_segment(label: str, value: str) -> str:
    """Return ``value`` if it is one plain path segment, or raise ValueError."""
    if not value or "/" in value or ".." in value or value.startswith("."):
        msg = f"{label} must be a plain path segment, got {value!r}"
        raise ValueError(msg)
    return value


def dataset_path(source: str, dataset: str) -> str:
    """Return the folder of a dataset's Parquet files, relative to the bucket."""
    return (
        f"{BRONZE_PREFIX}/{check_segment('source', source)}/"
        f"{check_segment('dataset', dataset)}"
    )


def partition_path(partition: Partition) -> str:
    """Return the folder of a partition's Parquet files, relative to the bucket."""
    key = check_segment("partition key", partition.key)
    return f"{dataset_path(partition.source, partition.dataset)}/{key}"


def file_path(partition: Partition, run_id: str) -> str:
    """Return the key of a partition run's Parquet file, relative to the bucket."""
    check_segment("run_id", run_id)
    if not (run_id.isascii() and run_id.isalnum()):
        msg = f"run_id must be ASCII alphanumeric, got {run_id!r}"
        raise ValueError(msg)
    return f"{partition_path(partition)}/{run_id}{PARQUET_SUFFIX}"


@dataclass(frozen=True)
class FileSummary:
    """What one bronze Parquet file holds for one partition and run."""

    path: str
    partition_key: str
    run_id: str
    rows: int
    digest: str


class PartitionWriter:
    """Stages one partition run's rows, then uploads them as the run's file."""

    def __init__(
        self,
        store: "BronzeParquet",
        partition: Partition,
        run_id: str,
        loaded_at: datetime,
    ) -> None:
        """Stage rows of ``partition`` run ``run_id`` in the store's DuckDB."""
        self._store = store
        self._connection = store.connection
        self._url = store.url(file_path(partition, run_id))
        self._values = (partition.key, run_id, loaded_at)
        self._key = store.key(file_path(partition, run_id))
        self.uploaded = False
        self.skipped = False
        self._numbers: list[int] = []
        self._payloads: list[str] = []
        self._hashes: list[str] = []
        self._connection.execute(
            "CREATE OR REPLACE TEMPORARY TABLE bronze_parquet_stage "
            "(record_no INTEGER, payload VARCHAR, payload_hash VARCHAR)"
        )

    def add(self, record_no: int, payload: str, payload_hash: str) -> None:
        """Stage one record."""
        self._numbers.append(record_no)
        self._payloads.append(payload)
        self._hashes.append(payload_hash)
        if len(self._numbers) >= BATCH_ROWS:
            self._flush()

    def _flush(self) -> None:
        if not self._numbers:
            return
        batch = pa.Table.from_arrays(
            [
                pa.array(self._numbers, pa.int32()),
                pa.array(self._payloads, pa.string()),
                pa.array(self._hashes, pa.string()),
            ],
            schema=STAGE_SCHEMA,
        )
        self._connection.register("bronze_parquet_batch", batch)
        try:
            self._connection.execute(
                "INSERT INTO bronze_parquet_stage SELECT * FROM bronze_parquet_batch"
            )
        finally:
            self._connection.unregister("bronze_parquet_batch")
        self._numbers.clear()
        self._payloads.clear()
        self._hashes.clear()

    def count(self) -> int:
        """Return the rows the file will hold: staged rows, duplicates removed."""
        self._flush()
        row = self._connection.execute(
            "SELECT count(DISTINCT payload_hash) FROM bronze_parquet_stage"
        ).fetchone()
        return 0 if row is None else int(row[0])

    def write(self) -> int:
        """Upload the staged rows as this run's file and return its row count.

        When the file already exists it is left as it is and the staged row
        count is returned.
        """
        if self._store.keys.exists(self._key):
            self.skipped = True
            return self.count()
        self._flush()
        row = self._connection.execute(
            "COPY (SELECT $1::VARCHAR AS partition_key, $2::VARCHAR AS run_id, "
            "$3::TIMESTAMPTZ AS loaded_at, record_no, payload, payload_hash "
            "FROM bronze_parquet_stage QUALIFY row_number() OVER "
            "(PARTITION BY payload_hash ORDER BY record_no) = 1 "
            "ORDER BY record_no) TO $4 "
            "(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)",
            [*self._values, self._url],
        ).fetchone()
        self.uploaded = True
        return 0 if row is None else int(row[0])

    def close(self) -> None:
        """Drop the staged rows."""
        self._numbers.clear()
        self._payloads.clear()
        self._hashes.clear()
        self._connection.execute("DROP TABLE IF EXISTS bronze_parquet_stage")

    def __enter__(self) -> Self:
        """Return this writer."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Drop the staged rows."""
        self.close()


class BronzeParquet:
    """Writes and reads bronze Parquet files through one DuckDB connection."""

    def __init__(
        self,
        connection: duckdb.DuckDBPyConnection,
        keys: Keys,
        bucket_url: str,
        prefix: str = "",
    ) -> None:
        """Use ``connection`` and ``keys``; keys go under ``prefix`` in the bucket.

        ``bucket_url`` is the URL of the bucket root, such as ``s3://lake/``.
        """
        self.connection = connection
        self.keys = keys
        self._bucket_url = bucket_url if bucket_url.endswith("/") else f"{bucket_url}/"
        self._prefix = prefix

    @classmethod
    def from_settings(cls, settings: Settings, prefix: str = "") -> "BronzeParquet":
        """Open DuckDB and a lake client on the configured bucket."""
        connection = connect(settings)
        keys = LakeClient.from_settings(settings)
        return cls(connection, keys, lake_url(settings, ""), prefix)

    def key(self, path: str) -> str:
        """Return the bucket key of ``path``."""
        return f"{self._prefix}{path}"

    def url_of_key(self, key: str) -> str:
        """Return the URL of a bucket key."""
        return f"{self._bucket_url}{key}"

    def url(self, path: str) -> str:
        """Return the URL of ``path``."""
        return self.url_of_key(self.key(path))

    def writer(
        self, partition: Partition, run_id: str, loaded_at: datetime
    ) -> PartitionWriter:
        """Return a writer of ``partition``'s file for run ``run_id``."""
        return PartitionWriter(self, partition, run_id, loaded_at)

    def summaries(self, source: str, dataset: str) -> list[FileSummary]:
        """Return, per file and run, the rows and payload digest of a dataset."""
        folder = self.url(f"{dataset_path(source, dataset)}/")
        files = self.connection.execute(
            "SELECT count(*) FROM glob($1)", [f"{folder}*/*{PARQUET_SUFFIX}"]
        ).fetchone()
        if files is None or not files[0]:
            return []
        rows = self.connection.execute(
            "SELECT filename, partition_key, run_id, count(*), "
            "md5(string_agg(payload_hash, ',' ORDER BY payload_hash)) "
            "FROM read_parquet($1, filename = true) GROUP BY ALL "
            "ORDER BY filename, partition_key, run_id",
            [f"{folder}*/*{PARQUET_SUFFIX}"],
        ).fetchall()
        return [
            FileSummary(
                str(name).removeprefix(folder), str(key), str(run), int(count), digest
            )
            for name, key, run, count, digest in rows
        ]

    def close(self) -> None:
        """Close the DuckDB connection."""
        self.connection.close()

    def __enter__(self) -> Self:
        """Return this store."""
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the DuckDB connection."""
        self.close()


ParquetFactory = Callable[[], AbstractContextManager[BronzeParquet]]


def parquet_from_settings() -> BronzeParquet:
    """Return the bronze Parquet store of the bucket configured by FOZ_LAKE_*."""
    return BronzeParquet.from_settings(Settings.load())
