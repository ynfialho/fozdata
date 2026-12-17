"""Bronze Parquet tests: the loader's dual write to MinIO and Postgres."""

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any, cast

import duckdb
import pytest
from fake_source import FakeSource, ListDataset, RowsDataset
from fake_source.clock import FakeClock
from fake_source.lake import PrefixedLake, minio_settings
from foz_bronze import parquet as parquet_module
from foz_bronze.ddl import table_identifier
from foz_bronze.loader import BronzeLoader, LoadResult, canonical_json, payload_hash
from foz_bronze.parquet import BronzeParquet, PartitionWriter, file_path
from foz_common.types import Partition
from foz_ingest.contract import Dataset
from foz_ingest.runner import Runner, RunnerConfig
from foz_lake.duckdb import connect as connect_duckdb
from psycopg import Connection, sql

DAY = "2026-11-03"
NEXT_DAY = "2026-11-04"
FIRST = date(2026, 11, 3)
SECOND = date(2026, 11, 4)
LOADED_AT = datetime(2026, 11, 5, 3, 0, tzinfo=UTC)
ROWS = 3
BIG = 25
SMALL_BATCH = 4
ROW_GROUP_SIZE = 122_880
COLUMNS = [
    ("partition_key", "VARCHAR"),
    ("run_id", "VARCHAR"),
    ("loaded_at", "TIMESTAMP WITH TIME ZONE"),
    ("record_no", "INTEGER"),
    ("payload", "VARCHAR"),
    ("payload_hash", "VARCHAR"),
]


@dataclass
class Harness:
    lake: PrefixedLake
    db: Connection[Any]
    parquet: BronzeParquet
    duck: duckdb.DuckDBPyConnection
    source: str
    config: RunnerConfig

    def ingest(
        self, dataset: Dataset, until: date = FIRST, *, force: bool = False
    ) -> None:
        results = Runner(self.lake, self.config).run(
            FakeSource(self.source, (dataset,)), None, FIRST, until, force=force
        )
        assert all(result.status == "complete" for result in results)

    def load(self, dataset: Dataset, key: str = DAY) -> LoadResult:
        loader = BronzeLoader(self.lake, self.db, self.parquet, now=lambda: LOADED_AT)
        return loader.load_partition(
            self.partition(dataset.name, key), dataset.schema_version, dataset.parse
        )

    def partition(self, dataset: str, key: str = DAY) -> Partition:
        return Partition(self.source, dataset, key)

    def files(self, dataset: str) -> list[str]:
        return sorted(
            {summary.path for summary in self.parquet.summaries(self.source, dataset)}
        )

    def read(self, path: str) -> list[tuple[Any, ...]]:
        return self.duck.execute(
            "SELECT * FROM read_parquet($1) ORDER BY record_no",
            [self.parquet.url(path)],
        ).fetchall()

    def postgres(self, dataset: str) -> list[tuple[Any, ...]]:
        query = sql.SQL(
            "SELECT partition_key, run_id, record_no, payload_hash FROM {} "
            "ORDER BY partition_key, record_no"
        ).format(table_identifier(self.source, dataset))
        return list(self.db.execute(query).fetchall())


@pytest.fixture
def h(
    lake: PrefixedLake,
    db: Connection[Any],
    parquet: BronzeParquet,
    source: str,
    clock: FakeClock,
) -> Iterator[Harness]:
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )
    with pytest.MonkeyPatch.context() as patch:
        settings = minio_settings(patch)
    duck = connect_duckdb(settings)
    try:
        yield Harness(lake, db, parquet, duck, source, config)
    finally:
        duck.close()


def test_load_writes_the_partition_file_with_the_documented_columns(
    h: Harness,
) -> None:
    rows = RowsDataset("rows", source=h.source, rows=ROWS)
    h.ingest(rows)
    result = h.load(rows)
    assert (result.status, result.records) == ("loaded", ROWS)
    assert result.run_id is not None
    path = file_path(h.partition("rows"), result.run_id)
    assert path == f"bronze/{h.source}/rows/{DAY}/{result.run_id}.parquet"
    assert h.files("rows") == [f"{DAY}/{result.run_id}.parquet"]
    url = h.parquet.url(path)
    described = h.duck.execute("DESCRIBE SELECT * FROM read_parquet($1)", [url])
    assert [(row[0], row[1]) for row in described.fetchall()] == COLUMNS
    stored = h.read(path)
    first = canonical_json({"id": 0, "day": DAY})
    assert stored[0] == (DAY, result.run_id, LOADED_AT, 1, first, payload_hash(first))
    assert [(row[0], row[1], row[3], row[5]) for row in stored] == h.postgres("rows")
    meta = h.duck.execute(
        "SELECT DISTINCT compression FROM parquet_metadata($1)", [url]
    ).fetchall()
    assert meta == [("ZSTD",)]


def test_row_groups_hold_122880_rows() -> None:
    seen: list[str] = []

    class Recording:
        def execute(self, query: str, params: object = None) -> "Recording":
            seen.append(query)
            return self

        def fetchone(self) -> tuple[int]:
            return (0,)

    writer = PartitionWriter(
        cast("duckdb.DuckDBPyConnection", Recording()),
        "s3://b/f.parquet",
        "s3://b",
        (DAY, "R1", LOADED_AT),
    )
    writer.write()
    assert any(f"ROW_GROUP_SIZE {ROW_GROUP_SIZE}" in query for query in seen)
    assert any("COMPRESSION zstd" in query for query in seen)


def test_duplicates_are_dropped_as_in_postgres(h: Harness) -> None:
    records = [{"id": 1}, {"id": 2}, {"id": 1}, {"id": 3}, {"id": 2}]
    dataset = ListDataset("items", records, source=h.source)
    h.ingest(dataset)
    result = h.load(dataset)
    assert result.run_id is not None
    stored = h.read(file_path(h.partition("items"), result.run_id))
    assert [row[3] for row in stored] == [1, 2, 4]
    assert [(row[0], row[1], row[3], row[5]) for row in stored] == h.postgres("items")


def test_reloading_a_new_run_replaces_the_partition_file(h: Harness) -> None:
    old = ListDataset("items", [{"id": 1}, {"id": 2}], source=h.source)
    h.ingest(old, SECOND)
    first = h.load(old)
    kept = h.load(old, NEXT_DAY)
    new = ListDataset("items", [{"id": 9}], source=h.source)
    h.ingest(new, force=True)
    second = h.load(new)
    assert first.run_id != second.run_id
    assert second.run_id is not None
    assert h.files("items") == [
        f"{DAY}/{second.run_id}.parquet",
        f"{NEXT_DAY}/{kept.run_id}.parquet",
    ]
    stored = h.read(file_path(h.partition("items"), second.run_id))
    assert [row[4] for row in stored] == [canonical_json({"id": 9})]


def test_loading_twice_keeps_one_file_and_no_duplicate_rows(h: Harness) -> None:
    rows = RowsDataset("rows", source=h.source, rows=ROWS)
    h.ingest(rows)
    h.load(rows)
    h.load(rows)
    (summary,) = h.parquet.summaries(h.source, "rows")
    assert summary.rows == ROWS


def test_rows_are_staged_in_batches(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(parquet_module, "BATCH_ROWS", SMALL_BATCH)
    rows = RowsDataset("rows", source=h.source, rows=BIG)
    h.ingest(rows)
    assert h.load(rows).records == BIG
    (summary,) = h.parquet.summaries(h.source, "rows")
    assert summary.rows == BIG


def test_a_parquet_failure_rolls_back_postgres(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = RowsDataset("rows", source=h.source, rows=ROWS)
    h.ingest(rows)
    h.load(rows)
    before = h.postgres("rows")

    def broken(_self: PartitionWriter) -> int:
        msg = "bucket is down"
        raise OSError(msg)

    monkeypatch.setattr(PartitionWriter, "write", broken)
    result = h.load(rows)
    assert result.status == "failed"
    assert "bucket is down" in str(result.error)
    assert h.postgres("rows") == before


def test_a_row_count_mismatch_fails_the_partition(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = RowsDataset("rows", source=h.source, rows=ROWS)
    h.ingest(rows)

    def short(_self: PartitionWriter) -> int:
        return ROWS - 1

    monkeypatch.setattr(PartitionWriter, "write", short)
    result = h.load(rows)
    assert result.status == "failed"
    assert f"Parquet got {ROWS - 1} rows but Postgres got {ROWS}" in str(result.error)


def test_summaries_of_a_dataset_without_files_are_empty(h: Harness) -> None:
    assert h.parquet.summaries(h.source, "rows") == []


def test_run_id_must_be_alphanumeric() -> None:
    with pytest.raises(ValueError, match="ASCII alphanumeric"):
        file_path(Partition("fake", "rows", DAY), "../x")


def test_root_gets_a_trailing_slash(h: Harness) -> None:
    store = BronzeParquet(h.duck, "s3://bucket/prefix")
    assert store.url("bronze/a") == "s3://bucket/prefix/bronze/a"
