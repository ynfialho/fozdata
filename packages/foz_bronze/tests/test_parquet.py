"""Bronze Parquet tests: the loader's dual write to MinIO and Postgres."""

import logging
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

    def load(
        self, dataset: Dataset, key: str = DAY, loaded_at: datetime = LOADED_AT
    ) -> LoadResult:
        loader = BronzeLoader(self.lake, self.db, self.parquet, now=lambda: loaded_at)
        return loader.load_partition(
            self.partition(dataset.name, key), dataset.schema_version, dataset.parse
        )

    def partition(self, dataset: str, key: str = DAY) -> Partition:
        return Partition(self.source, dataset, key)

    def latest(self, dataset: str, key: str) -> str:
        return max(
            path.rpartition("/")[2]
            for path in self.files(dataset)
            if path.startswith(f"{key}/")
        )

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


class NoKeys:
    def exists(self, key: str) -> bool:
        return False


def test_row_groups_hold_122880_rows() -> None:
    seen: list[str] = []

    class Recording:
        def execute(self, query: str, params: object = None) -> "Recording":
            seen.append(query)
            return self

        def fetchone(self) -> tuple[int]:
            return (0,)

    con = cast("duckdb.DuckDBPyConnection", Recording())
    store = BronzeParquet(con, NoKeys(), "s3://b/")
    store.writer(Partition("fake", "rows", DAY), "R1", LOADED_AT).write()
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


def test_reloading_a_new_run_adds_a_newer_file(h: Harness) -> None:
    old = ListDataset("items", [{"id": 1}, {"id": 2}], source=h.source)
    h.ingest(old, SECOND)
    first = h.load(old)
    kept = h.load(old, NEXT_DAY)
    new = ListDataset("items", [{"id": 9}], source=h.source)
    h.ingest(new, force=True)
    second = h.load(new)
    assert second.run_id is not None
    assert first.run_id is not None
    assert first.run_id < second.run_id
    assert h.files("items") == [
        f"{DAY}/{first.run_id}.parquet",
        f"{DAY}/{second.run_id}.parquet",
        f"{NEXT_DAY}/{kept.run_id}.parquet",
    ]
    assert h.latest("items", DAY) == f"{second.run_id}.parquet"
    stored = h.read(file_path(h.partition("items"), second.run_id))
    assert [row[4] for row in stored] == [canonical_json({"id": 9})]
    assert {row[1] for row in h.postgres("items") if row[0] == DAY} == {second.run_id}


def test_reloading_an_unchanged_run_never_rewrites_its_file(h: Harness) -> None:
    rows = RowsDataset("rows", source=h.source, rows=ROWS)
    h.ingest(rows)
    first = h.load(rows)
    assert first.run_id is not None
    later = datetime(2026, 11, 6, tzinfo=UTC)
    second = h.load(rows, loaded_at=later)
    assert (second.status, second.run_id) == ("loaded", first.run_id)
    stored = h.read(file_path(h.partition("rows"), first.run_id))
    assert {row[2] for row in stored} == {LOADED_AT}
    assert len(stored) == ROWS
    assert len(h.postgres("rows")) == ROWS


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


def two_runs(h: Harness) -> tuple[ListDataset, str]:
    old = ListDataset("items", [{"id": 1}, {"id": 2}], source=h.source)
    h.ingest(old)
    first = h.load(old)
    assert first.run_id is not None
    new = ListDataset("items", [{"id": 9}], source=h.source)
    h.ingest(new, force=True)
    return new, first.run_id


def assert_old_run_kept(
    h: Harness, old_run: str, before: list[tuple[Any, ...]]
) -> None:
    assert h.files("items") == [f"{DAY}/{old_run}.parquet"]
    assert h.latest("items", DAY) == f"{old_run}.parquet"
    assert h.postgres("items") == before
    assert {row[1] for row in before} == {old_run}


def test_a_count_mismatch_uploads_nothing_and_keeps_postgres(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    new, old_run = two_runs(h)
    before = h.postgres("items")
    uploads: list[str] = []
    original_count = PartitionWriter.count

    def short(self: PartitionWriter) -> int:
        return original_count(self) + 1

    def write(self: PartitionWriter) -> int:
        uploads.append("write")
        return 0

    monkeypatch.setattr(PartitionWriter, "count", short)
    monkeypatch.setattr(PartitionWriter, "write", write)
    result = h.load(new)
    assert result.status == "failed"
    assert "Parquet got 2 rows but Postgres got 1" in str(result.error)
    assert uploads == []
    assert_old_run_kept(h, old_run, before)


def test_an_upload_failure_leaves_no_file_and_keeps_postgres(
    h: Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    new, old_run = two_runs(h)
    before = h.postgres("items")

    def broken(self: PartitionWriter) -> int:
        msg = "bucket is down"
        raise OSError(msg)

    monkeypatch.setattr(PartitionWriter, "write", broken)
    result = h.load(new)
    assert result.status == "failed"
    assert "bucket is down" in str(result.error)
    assert_old_run_kept(h, old_run, before)


def test_a_failed_copy_to_the_bucket_leaves_no_object(h: Harness) -> None:
    key = h.parquet.key(f"bronze/{h.source}/rows/{DAY}/R1.parquet")
    url = h.parquet.url_of_key(key)
    with pytest.raises(duckdb.Error, match="boom"):
        h.duck.execute(
            "COPY (SELECT i, repeat(md5(i::VARCHAR), 4) AS p, "
            "CASE WHEN i = 300000 THEN error('boom') END AS e "
            "FROM range(400000) AS t(i)) TO $1 (FORMAT parquet, ROW_GROUP_SIZE 2048)",
            [url],
        )
    assert not h.lake.inner.exists(key)


def test_a_failed_commit_after_the_upload_keeps_the_newer_file(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    new, old_run = two_runs(h)
    before = h.postgres("items")
    table = table_identifier(h.source, "items")
    function = sql.Identifier(f"{h.source}_refuse_commit")
    h.db.execute(
        sql.SQL(
            "CREATE FUNCTION {}() RETURNS trigger LANGUAGE plpgsql AS "
            "$$BEGIN RAISE EXCEPTION 'commit refused'; END$$"
        ).format(function)
    )
    h.db.execute(
        sql.SQL(
            "CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON {} "
            "DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {}()"
        ).format(table, function)
    )
    try:
        with caplog.at_level(logging.WARNING, logger="foz_bronze"):
            result = h.load(new)
    finally:
        h.db.execute(sql.SQL("DROP TRIGGER refuse_commit ON {}").format(table))
        h.db.execute(sql.SQL("DROP FUNCTION {}()").format(function))
    assert result.status == "failed"
    assert "commit refused" in str(result.error)
    assert h.postgres("items") == before
    newest = h.latest("items", DAY)
    assert newest != f"{old_run}.parquet"
    assert len(h.files("items")) == len(["old", "new"])
    assert "the file stays as a newer snapshot" in caplog.text


def test_summaries_of_a_dataset_without_files_are_empty(h: Harness) -> None:
    assert h.parquet.summaries(h.source, "rows") == []


def test_run_id_must_be_alphanumeric() -> None:
    with pytest.raises(ValueError, match="ASCII alphanumeric"):
        file_path(Partition("fake", "rows", DAY), "R-1")


@pytest.mark.parametrize("bad", ["", "a/b", "..", "x..y", ".hidden"])
def test_path_segments_are_checked_before_any_lake_call(bad: str) -> None:
    store = BronzeParquet(
        cast("duckdb.DuckDBPyConnection", object()), NoKeys(), "s3://b/"
    )
    with pytest.raises(ValueError, match="plain path segment"):
        file_path(Partition("fake", "rows", DAY), bad)
    with pytest.raises(ValueError, match="plain path segment"):
        store.summaries(bad, "rows")
    with pytest.raises(ValueError, match="plain path segment"):
        store.summaries("fake", bad)


def test_keys_and_urls_go_under_the_prefix() -> None:
    store = BronzeParquet(
        cast("duckdb.DuckDBPyConnection", object()), NoKeys(), "s3://bucket", "t/"
    )
    assert store.key("bronze/a") == "t/bronze/a"
    assert store.url("bronze/a") == "s3://bucket/t/bronze/a"
