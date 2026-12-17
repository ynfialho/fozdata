"""Bronze Parquet files on the lake bucket, one per loaded partition.

Every complete partition is written to
``bronze/<source>/<dataset>/<partition_key>/<run_id>.parquet`` under the
bucket root, with the columns ``partition_key``, ``run_id``, ``loaded_at``,
``record_no``, ``payload`` (the canonical JSON text) and ``payload_hash``.
Files are zstd-compressed with row groups of 122880 rows.

Rows are staged in a DuckDB temporary table, which spills to the configured
temp directory, and written with duplicates removed by ``payload_hash`` (the
lowest ``record_no`` is kept), ordered by ``record_no``. Before writing, the
partition's folder is emptied: a COPY that writes no rows with ``OVERWRITE``
removes every earlier file of the partition, whatever its run_id, so a
partition never has rows of two runs. Every value, the file URL included, is
bound as a query parameter.
"""

from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from types import TracebackType
from typing import Self

import duckdb
import pyarrow as pa
from foz_common.settings import Settings
from foz_common.types import Partition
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


def partition_path(partition: Partition) -> str:
    """Return the folder of a partition's Parquet file, relative to the bucket."""
    return f"{BRONZE_PREFIX}/{partition.source}/{partition.dataset}/{partition.key}"


def file_path(partition: Partition, run_id: str) -> str:
    """Return the key of a partition run's Parquet file, relative to the bucket."""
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
    """Stages one partition's rows, then replaces its Parquet file."""

    def __init__(
        self,
        connection: duckdb.DuckDBPyConnection,
        url: str,
        folder: str,
        values: tuple[str, str, datetime],
    ) -> None:
        """Stage rows in ``connection``.

        ``values`` are the partition_key, run_id and loaded_at of every row.
        """
        self._connection = connection
        self._url = url
        self._folder = folder
        self._values = values
        self._numbers: list[int] = []
        self._payloads: list[str] = []
        self._hashes: list[str] = []
        connection.execute(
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

    def write(self) -> int:
        """Replace the partition's Parquet files with the staged rows.

        Returns the number of rows written, duplicates removed.
        """
        self._flush()
        self._connection.execute(
            "COPY (SELECT * FROM bronze_parquet_stage WHERE false) TO $1 "
            "(FORMAT parquet, OVERWRITE, PARTITION_BY (payload_hash))",
            [self._folder],
        )
        row = self._connection.execute(
            "COPY (SELECT $1::VARCHAR AS partition_key, $2::VARCHAR AS run_id, "
            "$3::TIMESTAMPTZ AS loaded_at, record_no, payload, payload_hash "
            "FROM bronze_parquet_stage QUALIFY row_number() OVER "
            "(PARTITION BY payload_hash ORDER BY record_no) = 1 "
            "ORDER BY record_no) TO $4 "
            "(FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 122880)",
            [*self._values, self._url],
        ).fetchone()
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

    def __init__(self, connection: duckdb.DuckDBPyConnection, root: str) -> None:
        """Use ``connection``; ``root`` is the URL every bronze path is under."""
        self._connection = connection
        self._root = root if root.endswith("/") else f"{root}/"

    @classmethod
    def from_settings(cls, settings: Settings, prefix: str = "") -> "BronzeParquet":
        """Open DuckDB on the lake bucket; paths go under ``prefix`` in it."""
        return cls(connect(settings), lake_url(settings, prefix))

    def url(self, path: str) -> str:
        """Return the URL of ``path`` under the root."""
        return f"{self._root}{path}"

    def writer(
        self, partition: Partition, run_id: str, loaded_at: datetime
    ) -> PartitionWriter:
        """Return a writer that replaces ``partition``'s file with run ``run_id``."""
        return PartitionWriter(
            self._connection,
            self.url(file_path(partition, run_id)),
            self.url(partition_path(partition)),
            (partition.key, run_id, loaded_at),
        )

    def summaries(self, source: str, dataset: str) -> list[FileSummary]:
        """Return, per file and run, the rows and payload digest of a dataset."""
        folder = self.url(f"{BRONZE_PREFIX}/{source}/{dataset}/")
        files = self._connection.execute(
            "SELECT count(*) FROM glob($1)", [f"{folder}*/*{PARQUET_SUFFIX}"]
        ).fetchone()
        if files is None or not files[0]:
            return []
        rows = self._connection.execute(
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
        self._connection.close()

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
