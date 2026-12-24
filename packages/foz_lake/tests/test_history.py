"""Tests for gold change batches: keys, batch records and the history reader."""

import logging
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pytest
from foz_lake import KeyExistsError, KeyNotFoundError
from foz_lake.history import (
    ABANDONED,
    COMMITTED,
    BatchRecord,
    CorruptBatchRecordError,
    batch_record_key,
    batch_records,
    history_keys,
    history_latest,
    staging_batches,
    staging_key,
    uncommitted_batches,
    write_batch_record,
)

B1 = f"{1:026d}"
B2 = f"{2:026d}"
B3 = f"{3:026d}"
ROOT = "root/"
LAST_ROW_ID = 9


class MemoryLake:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_bytes(self, key: str, data: bytes) -> None:
        if key in self.objects and self.objects[key] != data:
            raise KeyExistsError(key)
        self.objects[key] = data

    def get_bytes(self, key: str) -> bytes:
        if key not in self.objects:
            raise KeyNotFoundError(key)
        return self.objects[key]

    def list(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))


def record(
    batch_id: str, status: str = COMMITTED, base: str | None = None
) -> BatchRecord:
    return BatchRecord(
        batch_id=batch_id,
        dataset="items",
        status=COMMITTED if status == COMMITTED else ABANDONED,
        last_row_id=LAST_ROW_ID,
        rows=1,
        base=base,
    )


def test_keys_reject_bad_names_and_ids() -> None:
    assert staging_key("items", B1) == f"staging/items/{B1}.parquet"
    assert batch_record_key("items", B1) == f"gold/_batches/items/{B1}.json"
    with pytest.raises(ValueError, match="snake_case"):
        staging_key("../x", B1)
    with pytest.raises(ValueError, match="ULID"):
        staging_key("items", "nope")


def test_listings_skip_keys_outside_the_layout() -> None:
    lake = MemoryLake()
    for key in (
        f"staging/items/{B1}.parquet",
        "staging/items/notes.parquet",
        f"staging/items/{B2}.json",
        f"history/items/batch_month=2026-12/{B1}.parquet",
        f"history/items/batch_month=2026-13/{B2}.parquet",
        f"history/items/other/{B3}.parquet",
        "history/items/batch_month=2026-11/x.parquet",
    ):
        lake.put_bytes(f"{ROOT}{key}", b"x")

    assert staging_batches(lake, "items", ROOT) == [B1]
    assert history_keys(lake, "items", ROOT) == [
        f"history/items/batch_month=2026-12/{B1}.parquet"
    ]


def test_records_round_trip_and_mark_what_is_uncommitted() -> None:
    lake = MemoryLake()
    lake.put_bytes(f"{ROOT}staging/items/{B1}.parquet", b"x")
    lake.put_bytes(f"{ROOT}staging/items/{B2}.parquet", b"x")
    write_batch_record(lake, record(B1), ROOT)

    records = batch_records(lake, "items", ROOT)

    assert records == [record(B1)]
    assert uncommitted_batches(lake, "items", records, ROOT) == [B2]
    with pytest.raises(KeyExistsError):
        write_batch_record(lake, record(B1, ABANDONED), ROOT)


def test_keys_outside_the_record_layout_are_skipped() -> None:
    lake = MemoryLake()
    prefix = f"{ROOT}gold/_batches/items/"
    lake.put_bytes(f"{prefix}readme.json", b"{}")
    lake.put_bytes(f"{prefix}{B1}.txt", b"x")

    assert batch_records(lake, "items", ROOT) == []


@pytest.mark.parametrize(
    "data",
    [
        b"not json",
        record(B3).to_json(),
        record(B1).to_json().replace(b"committed", b"x"),
        b"{}",
    ],
)
def test_a_corrupt_record_fails_instead_of_reading_as_uncommitted(
    data: bytes,
) -> None:
    lake = MemoryLake()
    lake.put_bytes(f"{ROOT}staging/items/{B1}.parquet", b"x")
    lake.put_bytes(f"{ROOT}gold/_batches/items/{B1}.json", data)

    with pytest.raises(CorruptBatchRecordError, match="corrupt batch record"):
        batch_records(lake, "items", ROOT)


def test_a_record_written_past_another_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    lake = MemoryLake()
    write_batch_record(lake, record(B2), ROOT)

    with caplog.at_level(logging.WARNING):
        write_batch_record(lake, record(B3, base=None), ROOT)

    assert f"raced batches {B2}" in caplog.text


def write_version(
    folder: Path, name: str, rows: list[tuple[str, int, str, str]]
) -> str:
    path = folder / name
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(
        "create table v (item_id varchar, row_id bigint, label varchar, "
        "updated_at timestamptz)"
    )
    con.executemany("insert into v values (?, ?, ?, ?)", rows)
    con.execute("copy v to ? (format parquet)", [str(path)])
    con.close()
    return name


def test_history_latest_picks_the_newest_version_per_key(tmp_path: Path) -> None:
    older = write_version(
        tmp_path,
        f"history/items/batch_month=2026-11/{B1}.parquet",
        [("a", 1, "a1", "2026-11-01"), ("b", 2, "b1", "2026-11-01")],
    )
    newer = write_version(
        tmp_path,
        f"staging/items/{B2}.parquet",
        [("a", 1, "a2", "2026-12-01"), ("b", 2, "b-tie", "2026-11-01")],
    )
    con = duckdb.connect()

    relation = history_latest(
        con, [older, newer], ["item_id"], lambda key: str(tmp_path / key)
    )

    assert relation is not None
    rows = relation.order("item_id").fetchall()
    assert [(row[0], row[2], row[4]) for row in rows] == [
        ("a", "a2", B2),
        ("b", "b-tie", B2),
    ]
    before = history_latest(
        con,
        [older, newer],
        ["item_id"],
        lambda key: str(tmp_path / key),
        datetime(2026, 12, 3, tzinfo=UTC),
    )
    assert before is not None
    assert [row[2] for row in before.order("item_id").fetchall()] == ["a2", "b-tie"]
    earlier = history_latest(
        con,
        [older, newer],
        ["item_id"],
        lambda key: str(tmp_path / key),
        datetime(2026, 11, 15, tzinfo=UTC),
    )
    assert earlier is not None
    assert [row[2] for row in earlier.order("item_id").fetchall()] == ["a1", "b-tie"]
    assert history_latest(con, [], ["item_id"], str) is None
    with pytest.raises(ValueError, match="primary_key"):
        history_latest(con, [older], [], str)
