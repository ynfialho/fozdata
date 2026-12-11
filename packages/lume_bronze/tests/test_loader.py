"""Bronze loader tests against MinIO and the compose Postgres."""

import hashlib
import logging
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID

import pytest
from fake_source import (
    CsvFileDataset,
    FakeSource,
    ListDataset,
    RowsDataset,
)
from fake_source.clock import FakeClock
from fake_source.database import connect_postgres
from fake_source.lake import PrefixedLake
from lume_bronze.ddl import table_identifier, table_name
from lume_bronze.loader import BronzeLoader, LoadResult, canonical_json
from lume_common.types import Partition
from lume_ingest.contract import Dataset
from lume_ingest.manifest import ManifestStore, begin
from lume_ingest.runner import Runner, RunnerConfig
from psycopg import Connection, sql

DAY = "2026-11-03"
NEXT_DAY = "2026-11-04"
FIRST = date(2026, 11, 3)
SECOND = date(2026, 11, 4)
MAX_LOAD_SECONDS = 30.0
PERF_ROWS = 100_000
ROWS = 3
NUL_COUNT = 3
NON_FINITE = 3
CONCURRENT_ROWS = 3000
WORKERS = 2
LOCK_WAIT_SECONDS = 0.5
LOAD_TIMEOUT_SECONDS = 10
DROPPED = 2
BIG = 5


Ingest = Callable[..., None]


@pytest.fixture
def ingest(lake: PrefixedLake, clock: FakeClock) -> Ingest:
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )

    def run(
        source: str, dataset: Dataset, until: date = FIRST, *, force: bool = False
    ) -> None:
        results = Runner(lake, config).run(
            FakeSource(source, (dataset,)), None, FIRST, until, force=force
        )
        assert all(result.status in {"complete", "failed"} for result in results)

    return run


def table(
    db: Connection[Any], source: str, dataset: str, key: str | None = None
) -> Any:
    query = sql.SQL(
        "SELECT partition_key, run_id, record_no, payload, payload_hash "
        "FROM {} WHERE (%(key)s::text IS NULL OR partition_key = %(key)s) "
        "ORDER BY partition_key, record_no"
    ).format(table_identifier(source, dataset))
    return db.execute(query, {"key": key}).fetchall()


def count(db: Connection[Any], source: str, dataset: str) -> int:
    return len(table(db, source, dataset))


def load(
    lake: PrefixedLake,
    db: Connection[Any],
    source: str,
    dataset: Dataset,
    key: str = DAY,
) -> LoadResult:
    return BronzeLoader(lake, db).load_partition(
        Partition(source, dataset.name, key),
        dataset.schema_version,
        dataset.parse,
    )


def test_loading_the_same_partition_twice_keeps_the_row_count(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    rows = RowsDataset("rows", source=source, rows=BIG)
    ingest(source, rows)
    first = load(lake, db, source, rows)
    second = load(lake, db, source, rows)
    assert (first.status, first.records) == ("loaded", BIG)
    assert (second.status, second.records) == ("loaded", BIG)
    assert count(db, source, "rows") == BIG


def test_rows_have_the_documented_shape(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    rows = RowsDataset("rows", source=source, rows=2)
    ingest(source, rows)
    result = load(lake, db, source, rows)
    stored = table(db, source, "rows")
    assert [row[0] for row in stored] == [DAY, DAY]
    assert {row[1] for row in stored} == {result.run_id}
    assert [row[2] for row in stored] == [1, 2]
    assert stored[0][3] == {"day": DAY, "id": 0}
    text = canonical_json({"id": 0, "day": DAY})
    assert stored[0][4] == hashlib.md5(text.encode(), usedforsecurity=False).hexdigest()
    columns = dict(
        db.execute(
            "SELECT column_name, data_type FROM information_schema.columns "
            "WHERE table_schema = 'bronze' AND table_name = %s",
            (table_name(source, "rows"),),
        ).fetchall()
    )
    assert columns == {
        "partition_key": "text",
        "run_id": "text",
        "schema_version": "integer",
        "loaded_at": "timestamp with time zone",
        "record_no": "integer",
        "payload": "jsonb",
        "payload_hash": "text",
    }
    indexes = db.execute(
        "SELECT indexdef FROM pg_indexes WHERE schemaname = 'bronze' "
        "AND tablename = %s",
        (table_name(source, "rows"),),
    ).fetchall()
    assert any("(partition_key)" in str(row[0]) for row in indexes)


def test_reloading_replaces_only_that_partition(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    old = ListDataset("items", [{"id": 1}, {"id": 2}], source=source)
    ingest(source, old, SECOND)
    load(lake, db, source, old, DAY)
    load(lake, db, source, old, NEXT_DAY)
    new = ListDataset("items", [{"id": 9}], source=source)
    ingest(source, new, force=True)
    result = load(lake, db, source, new, DAY)
    assert result.records == 1
    assert [row[3] for row in table(db, source, "items", DAY)] == [{"id": 9}]
    assert count(db, source, "items") == ROWS


def test_exact_duplicates_load_once_and_the_log_says_how_many(
    lake: PrefixedLake,
    ingest: Ingest,
    db: Connection[Any],
    source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    records: Sequence[dict[str, Any]] = [
        {"id": 1, "a": 1},
        {"a": 1, "id": 1},
        {"id": 2},
        {"id": 1, "a": 1},
        {"id": 3},
    ]
    dataset = ListDataset("items", records, source=source)
    ingest(source, dataset)
    with caplog.at_level(logging.INFO, logger="lume_bronze"):
        result = load(lake, db, source, dataset)
    assert (result.records, result.dropped) == (ROWS, DROPPED)
    stored = table(db, source, "items")
    assert [row[3] for row in stored] == [{"id": 1, "a": 1}, {"id": 2}, {"id": 3}]
    assert [row[2] for row in stored] == [1, 3, 5]
    assert len({row[4] for row in stored}) == ROWS
    assert "3 records, 2 duplicates dropped" in caplog.text
    assert result.log_record()["dropped_duplicates"] == DROPPED


def test_equal_payloads_in_different_partitions_are_both_kept(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = ListDataset("items", [{"id": 1}], source=source)
    ingest(source, dataset, SECOND)
    load(lake, db, source, dataset, DAY)
    load(lake, db, source, dataset, NEXT_DAY)
    assert count(db, source, "items") == DROPPED


def test_file_dataset_loads_through_parse(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = CsvFileDataset("files", source=source, rows=ROWS)
    ingest(source, dataset)
    result = load(lake, db, source, dataset)
    assert result.records == ROWS
    assert [row[3] for row in table(db, source, "files")] == [
        {"id": str(n), "value": f"{DAY}-{n}"} for n in range(ROWS)
    ]


def test_file_dataset_without_a_parser_fails_cleanly(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = CsvFileDataset("files", source=source)
    ingest(source, dataset)
    result = BronzeLoader(lake, db).load_partition(
        Partition(source, "files", DAY), 1, None
    )
    assert result.status == "failed"
    assert "needs a parser" in str(result.error)


def test_partition_never_ingested_is_skipped_with_a_warning(
    lake: PrefixedLake,
    db: Connection[Any],
    source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    dataset = RowsDataset("rows", source=source)
    with caplog.at_level(logging.WARNING, logger="lume_bronze"):
        result = load(lake, db, source, dataset)
    assert result.status == "skipped"
    assert "no complete run" in caplog.text
    assert any(record.levelno == logging.WARNING for record in caplog.records)


def test_partition_whose_only_run_failed_is_skipped_with_a_warning(
    lake: PrefixedLake,
    ingest: Ingest,
    db: Connection[Any],
    source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    dataset = RowsDataset("rows", source=source, fail_after=1)
    ingest(source, dataset)
    with caplog.at_level(logging.WARNING, logger="lume_bronze"):
        result = load(lake, db, source, dataset)
    assert result.status == "skipped"
    assert "no complete run" in caplog.text


def test_failed_rerun_still_loads_the_last_complete_run(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    good = RowsDataset("rows", source=source, rows=BIG)
    ingest(source, good)
    complete = ManifestStore(lake).latest(Partition(source, "rows", DAY), 1)
    assert complete is not None
    bad = RowsDataset("rows", source=source, rows=BIG, fail_after=1)
    ingest(source, bad, force=True)
    latest = ManifestStore(lake).latest(Partition(source, "rows", DAY), 1)
    assert latest is not None
    assert latest.status == "failed"
    assert latest.latest_run_id != complete.latest_run_id
    result = load(lake, db, source, good)
    assert (result.status, result.run_id, result.records) == (
        "loaded",
        complete.latest_run_id,
        BIG,
    )


def test_running_rerun_still_loads_the_last_complete_run(
    lake: PrefixedLake,
    clock: FakeClock,
    ingest: Ingest,
    db: Connection[Any],
    source: str,
) -> None:
    dataset = RowsDataset("rows", source=source, rows=2)
    ingest(source, dataset)
    store = ManifestStore(lake)
    partition = Partition(source, "rows", DAY)
    complete = store.latest(partition, 1)
    assert complete is not None
    store.append(begin(complete, complete.target, "RERUNINPROGRESS", clock.now()))
    result = load(lake, db, source, dataset)
    assert (result.status, result.run_id) == ("loaded", complete.latest_run_id)


def test_failure_while_loading_rolls_the_partition_back(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = CsvFileDataset("files", source=source, rows=ROWS)
    ingest(source, dataset)
    assert load(lake, db, source, dataset).records == ROWS

    def broken(raw: Any) -> Any:
        yield {"id": "x"}
        msg = "bad file"
        raise ValueError(msg)

    result = BronzeLoader(lake, db).load_partition(
        Partition(source, "files", DAY), 1, broken
    )
    assert result.status == "failed"
    assert "bad file" in str(result.error)
    assert count(db, source, "files") == ROWS


def test_nul_characters_are_removed_and_counted(
    lake: PrefixedLake,
    ingest: Ingest,
    db: Connection[Any],
    source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    record = {"a\u0000b": "x\u0000y", "list": ["\u0000", "ok"]}
    dataset = ListDataset("items", [record], source=source)
    ingest(source, dataset)
    with caplog.at_level(logging.INFO, logger="lume_bronze"):
        result = load(lake, db, source, dataset)
    assert result.status == "loaded"
    assert result.nul_removed == NUL_COUNT
    assert table(db, source, "items")[0][3] == {"ab": "xy", "list": ["", "ok"]}
    assert "3 NUL characters removed" in caplog.text


def test_non_finite_numbers_become_null_and_are_counted(
    lake: PrefixedLake,
    ingest: Ingest,
    db: Connection[Any],
    source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    record = {"a": float("nan"), "b": float("inf"), "c": -float("inf"), "d": 1.5}
    dataset = ListDataset("items", [record], source=source)
    ingest(source, dataset)
    with caplog.at_level(logging.INFO, logger="lume_bronze"):
        result = load(lake, db, source, dataset)
    assert result.non_finite == NON_FINITE
    assert table(db, source, "items")[0][3] == {
        "a": None,
        "b": None,
        "c": None,
        "d": 1.5,
    }
    assert "3 non-finite numbers set to null" in caplog.text


def test_canonical_json_rejects_non_finite_floats_it_did_not_convert() -> None:
    assert canonical_json({"a": float("nan")}) == '{"a":null}'


def test_parsed_dates_decimals_and_uuids_become_strings(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = CsvFileDataset("files", source=source)
    ingest(source, dataset)
    identifier = UUID("12345678-1234-5678-1234-567812345678")

    def parse(raw: Any) -> Iterator[dict[str, Any]]:
        yield {
            "d": date(2026, 11, 3),
            "t": datetime(2026, 11, 3, 4, 5, 6, tzinfo=UTC),
            "m": Decimal("1.50"),
            "u": identifier,
            "n": (1, None, True),
        }

    result = BronzeLoader(lake, db).load_partition(
        Partition(source, "files", DAY), 1, parse
    )
    assert result.status == "loaded"
    assert table(db, source, "files")[0][3] == {
        "d": "2026-11-03",
        "t": "2026-11-03T04:05:06+00:00",
        "m": "1.50",
        "u": str(identifier),
        "n": [1, None, True],
    }


def test_unsupported_value_types_fail_the_partition_naming_the_type(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = CsvFileDataset("files", source=source)
    ingest(source, dataset)
    cases: list[tuple[object, str]] = [
        (object(), "object"),
        ({1, 2}, "set"),
        (b"raw", "bytes"),
    ]
    for value, type_name in cases:

        def parse(raw: Any, value: object = value) -> Iterator[dict[str, Any]]:
            yield {"v": value}

        result = BronzeLoader(lake, db).load_partition(
            Partition(source, "files", DAY), 1, parse
        )
        assert result.status == "failed"
        assert f"type {type_name}" in str(result.error)


def test_non_string_keys_fail_the_partition(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = CsvFileDataset("files", source=source)
    ingest(source, dataset)

    def parse(raw: Any) -> Iterator[dict[str, Any]]:
        bad: dict[Any, Any] = {1: "x"}
        yield bad

    result = BronzeLoader(lake, db).load_partition(
        Partition(source, "files", DAY), 1, parse
    )
    assert result.status == "failed"
    assert "key of type int" in str(result.error)


def test_concurrent_loads_of_one_partition_leave_one_copy(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = RowsDataset("rows", source=source, rows=CONCURRENT_ROWS)
    ingest(source, dataset)
    load(lake, db, source, dataset)
    barrier = threading.Barrier(WORKERS)

    def work() -> LoadResult:
        connection = connect_postgres()
        with connection:
            barrier.wait()
            return load(lake, connection, source, dataset)

    with ThreadPoolExecutor(WORKERS) as pool:
        results = [
            future.result() for future in [pool.submit(work) for _ in range(WORKERS)]
        ]
    assert {result.status for result in results} == {"loaded"}
    assert count(db, source, "rows") == CONCURRENT_ROWS


def test_load_waits_for_the_partition_lock(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    dataset = RowsDataset("rows", source=source, rows=ROWS)
    ingest(source, dataset)
    load(lake, db, source, dataset)
    holder = connect_postgres()
    with holder, ThreadPoolExecutor(1) as pool:
        with holder.transaction():
            holder.execute(
                "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))",
                (table_name(source, "rows"), DAY),
            )
            blocked = pool.submit(load, lake, connect_postgres(), source, dataset)
            with pytest.raises(FutureTimeoutError):
                blocked.result(timeout=LOCK_WAIT_SECONDS)
        assert blocked.result(timeout=LOAD_TIMEOUT_SECONDS).status == "loaded"
    assert count(db, source, "rows") == ROWS


def test_reloading_replaces_the_partition_across_schema_versions(
    lake: PrefixedLake, ingest: Ingest, db: Connection[Any], source: str
) -> None:
    first = RowsDataset("rows", source=source, rows=2, schema_version=1)
    second = RowsDataset("rows", source=source, rows=ROWS, schema_version=2)
    ingest(source, first)
    ingest(source, second)
    load(lake, db, source, first)
    assert {row[0] for row in db.execute(version_query(source)).fetchall()} == {1}
    load(lake, db, source, second)
    versions = db.execute(version_query(source)).fetchall()
    assert [tuple(row) for row in versions] == [(2, ROWS)]


def version_query(source: str) -> sql.Composed:
    return sql.SQL(
        "SELECT schema_version, count(*) FROM {} GROUP BY schema_version"
    ).format(table_identifier(source, "rows"))


def test_skip_warning_names_the_schema_version(
    lake: PrefixedLake,
    ingest: Ingest,
    db: Connection[Any],
    source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    dataset = RowsDataset("rows", source=source, schema_version=1)
    ingest(source, dataset)
    newer = RowsDataset("rows", source=source, schema_version=2)
    with caplog.at_level(logging.WARNING, logger="lume_bronze"):
        result = load(lake, db, source, newer)
    assert result.status == "skipped"
    assert "no complete run at schema_version 2" in caplog.text


@pytest.mark.performance
def test_loads_one_hundred_thousand_records_quickly(
    lake: PrefixedLake,
    ingest: Ingest,
    db: Connection[Any],
    source: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    dataset = RowsDataset("rows", source=source, rows=PERF_ROWS)
    ingest(source, dataset)
    started = time.perf_counter()
    result = load(lake, db, source, dataset)
    elapsed = time.perf_counter() - started
    logging.getLogger(__name__).info("loaded %d records in %.2fs", PERF_ROWS, elapsed)
    assert result.records == PERF_ROWS
    assert count(db, source, "rows") == PERF_ROWS
    assert elapsed < MAX_LOAD_SECONDS
