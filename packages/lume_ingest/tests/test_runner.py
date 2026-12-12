"""Runner tests against MinIO with the fake source (acceptance items 1-4, 6-8)."""

import io
import json
import logging
from collections.abc import Callable, Iterable
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from typing import Any

import pytest
from fake_source import (
    HTTP,
    CsvFileDataset,
    DerivedDataset,
    FakeSource,
    RowsDataset,
    make_source,
)
from fake_source.clock import FakeClock
from fake_source.lake import FaultyLake, PrefixedLake
from lume_common.types import Partition
from lume_http import HttpClient, HttpConfig
from lume_ingest.contract import Dataset, Source
from lume_ingest.manifest import Manifest, ManifestStore, Target, begin
from lume_ingest.runner import (
    NOT_REPLAYABLE,
    LakeUpstreamReader,
    PartitionResult,
    Runner,
    RunnerConfig,
    TodayFor,
    UpstreamNotReadyError,
    iter_ndjson_gzip,
    new_run_id,
)
from lume_lake import paths

DAY = date(2026, 11, 3)
NEXT_DAY = date(2026, 11, 4)
MANY_ROWS = 120_000
PART_SIZE = 50_000
EXPECTED_PARTS = 3
FAIL_AFTER = 60_000
ROWS = 3
ULID_LENGTH = 26
LOG_KEYS = {
    "source",
    "dataset",
    "partition",
    "run_id",
    "records",
    "status",
    "duration_s",
}


def runner(lake: PrefixedLake, clock: FakeClock, **changes: Any) -> Runner:
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )
    return Runner(lake, replace(config, **changes))


def latest(lake: PrefixedLake, partition: Partition) -> Manifest:
    manifest = ManifestStore(lake).latest(partition, 1)
    assert manifest is not None
    return manifest


def records_of(lake: PrefixedLake, manifest: Manifest) -> list[dict[str, object]]:
    return [
        record
        for key in manifest.files
        for record in iter_ndjson_gzip(lake.get_bytes(key))
    ]


def rows_source(**rows: Any) -> FakeSource:
    return FakeSource("fake", (RowsDataset("rows", **rows),))


def test_same_range_twice_writes_once_then_skips(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = rows_source()
    first = runner(lake, clock).run(source, None, DAY, NEXT_DAY)
    keys_after_first = lake.list("raw/")
    second = runner(lake, clock).run(source, None, DAY, NEXT_DAY)
    assert [r.status for r in first] == ["complete", "complete"]
    assert [r.status for r in second] == ["skipped", "skipped"]
    assert [r.run_id for r in second] == [r.run_id for r in first]
    assert [r.records for r in second] == [ROWS, ROWS]
    assert lake.list("raw/") == keys_after_first
    manifest = latest(lake, Partition("fake", "rows", DAY.isoformat()))
    assert manifest.is_complete
    assert manifest.record_count == ROWS
    assert records_of(lake, manifest) == [
        {"id": n, "day": DAY.isoformat()} for n in range(ROWS)
    ]


def test_force_creates_a_new_run_and_keeps_the_first(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = rows_source()
    partition = Partition("fake", "rows", DAY.isoformat())
    first = runner(lake, clock).run(source, ["rows"], DAY, DAY)[0]
    forced = runner(lake, clock).run(source, ["rows"], DAY, DAY, force=True)[0]
    assert forced.status == "complete"
    assert forced.run_id is not None
    assert first.run_id is not None
    assert forced.run_id != first.run_id
    for run_id in (first.run_id, forced.run_id):
        prefix = paths.raw_run_prefix(partition, 1, run_id)
        assert lake.list(prefix) == [f"{prefix}part-00000.ndjson.gz"]
    manifest = latest(lake, partition)
    assert manifest.latest_run_id == forced.run_id
    assert [run.run_id for run in manifest.runs] == [first.run_id]
    assert manifest.runs[0].status == "complete"


def test_mid_run_failure_leaves_failed_and_next_run_redoes(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    dataset = RowsDataset("rows", rows=MANY_ROWS, fail_after=FAIL_AFTER)
    source = FakeSource("fake", (dataset,))
    partition = Partition("fake", "rows", DAY.isoformat())
    failed = runner(lake, clock).run(source, None, DAY, DAY)[0]
    assert failed.status == "failed"
    assert failed.error is not None
    assert "SimulatedFailureError" in failed.error
    manifest = latest(lake, partition)
    assert manifest.status == "failed"
    assert manifest.latest_run_id == failed.run_id
    assert failed.run_id is not None
    failed_prefix = paths.raw_run_prefix(partition, 1, failed.run_id)
    assert lake.list(failed_prefix) == [f"{failed_prefix}part-00000.ndjson.gz"]

    dataset.fail_after = None
    redone = runner(lake, clock).run(source, None, DAY, DAY)[0]
    assert redone.status == "complete"
    assert redone.run_id != failed.run_id
    assert redone.records == MANY_ROWS
    assert latest(lake, partition).runs[-1].status == "failed"
    assert lake.list(failed_prefix) == [f"{failed_prefix}part-00000.ndjson.gz"]


def test_stale_running_manifest_is_redone(lake: PrefixedLake, clock: FakeClock) -> None:
    source = rows_source()
    partition = Partition("fake", "rows", DAY.isoformat())
    target = runner(lake, clock)
    store = ManifestStore(lake)
    crashed = begin(None, Target(partition, 1, "ndjson"), "CRASHED", clock.now())
    store.append(crashed)
    result = target.run(source, None, DAY, DAY)[0]
    assert result.status == "complete"
    assert latest(lake, partition).runs[0].status == "running"


def test_120k_records_make_three_parts(lake: PrefixedLake, clock: FakeClock) -> None:
    source = rows_source(rows=MANY_ROWS)
    result = runner(lake, clock).run(source, None, DAY, DAY)[0]
    assert result.records == MANY_ROWS
    manifest = latest(lake, Partition("fake", "rows", DAY.isoformat()))
    assert result.run_id is not None
    prefix = paths.raw_run_prefix(manifest.partition, 1, result.run_id)
    expected = [f"{prefix}part-{n:05d}.ndjson.gz" for n in range(EXPECTED_PARTS)]
    assert lake.list(prefix) == expected
    assert list(manifest.files) == expected
    sizes = [sum(1 for _ in iter_ndjson_gzip(lake.get_bytes(key))) for key in expected]
    assert sizes == [PART_SIZE, PART_SIZE, MANY_ROWS - 2 * PART_SIZE]


def test_file_source_stores_the_original_file_and_parse_round_trips(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    dataset = CsvFileDataset("files")
    source = FakeSource("fake", (dataset,))
    result = runner(lake, clock).run(source, None, DAY, DAY)[0]
    assert result.status == "complete"
    assert result.records is None
    manifest = latest(lake, Partition("fake", "files", DAY.isoformat()))
    assert manifest.raw_format == "file"
    (key,) = manifest.files
    assert result.run_id is not None
    assert key.startswith(paths.raw_run_prefix(manifest.partition, 1, result.run_id))
    stored = lake.get_bytes(key)
    with HttpClient(HTTP) as http:
        original = b"".join(dataset.download(manifest.partition, http))
    assert stored == original
    rows = list(dataset.parse(io.BytesIO(stored)))
    assert rows == [
        {"id": str(n), "value": f"{DAY.isoformat()}-{n}"} for n in range(dataset.rows)
    ]


def test_dependent_is_blocked_until_upstream_is_complete(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = make_source()
    blocked = runner(lake, clock).run(source, ["doubled"], DAY, DAY)[0]
    assert blocked.status == "blocked"
    assert blocked.run_id is None
    assert blocked.error is not None
    assert "rows" in blocked.error
    assert lake.list("raw/fake/doubled/") == []


def test_dependent_runs_after_upstream_and_reads_its_records(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = make_source()
    results = runner(lake, clock).run(source, None, DAY, DAY)
    assert [(r.partition.dataset, r.status) for r in results] == [
        ("rows", "complete"),
        ("doubled", "complete"),
        ("files", "complete"),
    ]
    manifest = latest(lake, Partition("fake", "doubled", DAY.isoformat()))
    assert records_of(lake, manifest) == [
        {"id": 2 * n, "from": "rows"} for n in range(ROWS)
    ]


def test_dependent_reads_a_file_upstream_through_parse(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = FakeSource(
        "fake",
        (CsvFileDataset("files"), DerivedDataset("doubled", upstream_name="files")),
    )
    results = runner(lake, clock).run(source, None, DAY, DAY)
    assert [r.status for r in results] == ["complete", "complete"]
    reader = LakeUpstreamReader(lake, "fake", {"files": source.datasets[0]})
    rows = list(reader.records("files", DAY.isoformat()))
    assert [row["id"] for row in rows] == ["0", "1", "2", "3"]
    doubled = latest(lake, Partition("fake", "doubled", DAY.isoformat()))
    assert [r["id"] for r in records_of(lake, doubled)] == ["00", "11", "22", "33"]


def test_upstream_reader_refuses_undeclared_and_incomplete(
    lake: PrefixedLake,
) -> None:
    rows = RowsDataset("rows")
    reader = LakeUpstreamReader(lake, "fake", {"rows": rows})
    with pytest.raises(UpstreamNotReadyError, match="depends_on"):
        list(reader.records("other", DAY.isoformat()))
    with pytest.raises(UpstreamNotReadyError, match="not complete"):
        list(reader.records("rows", DAY.isoformat()))


def test_lookback_redoes_recent_complete_partitions(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    dataset = RowsDataset("rows", lookback_days=2)
    source = FakeSource("fake", (dataset,))
    today = clock.wall.date()
    first_day = date(2026, 12, 5)
    first = runner(lake, clock).run(source, None, first_day, date(2026, 12, 9))
    assert {r.status for r in first} == {"complete"}
    by_key = {r.partition.key: r.run_id for r in first}

    again = runner(lake, clock).run(source, None, first_day, first_day)
    statuses = {r.partition.key: (r.status, r.run_id) for r in again}
    assert statuses == {
        "2026-12-05": ("skipped", by_key["2026-12-05"]),
        "2026-12-08": ("complete", statuses["2026-12-08"][1]),
        "2026-12-09": ("complete", statuses["2026-12-09"][1]),
    }
    for key in ("2026-12-08", "2026-12-09"):
        assert statuses[key][1] != by_key[key]
        manifest = latest(lake, Partition("fake", "rows", key))
        assert manifest.latest_run_id == statuses[key][1]
        assert [run.run_id for run in manifest.runs] == [by_key[key]]
    assert today.isoformat() not in statuses


def test_partition_log_lines_are_json_with_the_required_keys(
    lake: PrefixedLake, clock: FakeClock, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="lume_ingest.runner")
    runner(lake, clock).run(rows_source(), None, DAY, DAY)
    lines = [
        json.loads(r.getMessage()) for r in caplog.records if r.levelno == logging.INFO
    ]
    assert len(lines) == 1
    assert set(lines[0]) == LOG_KEYS
    assert lines[0]["status"] == "complete"
    assert lines[0]["records"] == ROWS
    assert lines[0]["duration_s"] > 0


def test_on_result_receives_every_partition(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    seen: list[PartitionResult] = []
    runner(lake, clock, on_result=seen.append).run(rows_source(), None, DAY, NEXT_DAY)
    assert [r.partition.key for r in seen] == [DAY.isoformat(), NEXT_DAY.isoformat()]


def test_failed_result_log_has_error(lake: PrefixedLake, clock: FakeClock) -> None:
    result = runner(lake, clock).run(rows_source(fail_after=1), None, DAY, DAY)[0]
    assert set(result.log_record()) == LOG_KEYS | {"error"}


def test_concurrent_claim_loses_without_writing(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = rows_source()
    partition = Partition("fake", "rows", DAY.isoformat())
    store = ManifestStore(lake)
    rival = begin(None, Target(partition, 1, "ndjson"), "RIVAL", clock.now())

    class RacingLake(PrefixedLake):
        raced = False

        def list(self, prefix: str) -> list[str]:
            found = list(super().list(prefix))
            if not self.raced and prefix.endswith("_manifest/"):
                self.raced = True
                store.append(rival)
            return found

    racing = RacingLake(lake.inner, lake.prefix)
    result = runner(racing, clock).run(source, None, DAY, DAY)[0]
    assert result.status == "failed"
    assert result.error is not None
    assert "ManifestConflictError" in result.error
    assert latest(lake, partition).latest_run_id == "RIVAL"
    assert lake.list("raw/fake/rows/v1/2026-11-03/0") == []


def test_cassette_hook_wraps_each_partition(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    entered: list[str] = []

    class Hook:
        def __init__(self, partition: Partition) -> None:
            entered.append(partition.key)

        def __enter__(self) -> None:
            return None

        def __exit__(self, *_: object) -> None:
            return None

    runner(lake, clock, around_partition=Hook).run(rows_source(), None, DAY, NEXT_DAY)
    assert entered == [DAY.isoformat(), NEXT_DAY.isoformat()]


def test_rejects_inverted_range(lake: PrefixedLake, clock: FakeClock) -> None:
    with pytest.raises(ValueError, match="until"):
        runner(lake, clock).run(rows_source(), None, NEXT_DAY, DAY)


def test_rejects_partitions_of_another_dataset(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = FakeSource("fake", (RowsDataset("rows", source="other"),))
    with pytest.raises(ValueError, match="returned partition"):
        runner(lake, clock).run(source, None, DAY, DAY)


def test_max_records_completes_the_partition_with_a_sample(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = rows_source()
    result = runner(lake, clock, max_records=2).run(source, None, DAY, DAY)[0]
    assert (result.status, result.records) == ("complete", 2)
    manifest = latest(lake, Partition("fake", "rows", DAY.isoformat()))
    assert records_of(lake, manifest) == [
        {"id": n, "day": DAY.isoformat()} for n in range(2)
    ]


def test_rejects_non_positive_max_records() -> None:
    with pytest.raises(ValueError, match="max_records"):
        RunnerConfig(max_records=0)


def test_rejects_non_positive_part_size() -> None:
    with pytest.raises(ValueError, match="part_size"):
        RunnerConfig(part_size=0)


def test_dataset_http_config_overrides_the_source(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    own = HttpConfig(base_url="https://own.invalid", requests_per_second=1.0)
    used: list[HttpConfig] = []

    def factory(config: HttpConfig) -> HttpClient:
        used.append(config)
        return HttpClient(config)

    source = FakeSource(
        "fake", (RowsDataset("rows"), RowsDataset("other", http_config=own))
    )
    runner(lake, clock, http_factory=factory).run(source, None, DAY, DAY)
    assert used == [HTTP, own]


def test_new_run_id_is_a_sortable_ulid(clock: FakeClock) -> None:
    earlier = new_run_id(clock.now(), 2**80 - 1)
    later = new_run_id(clock.now(), 0)
    assert len(earlier) == len(later) == ULID_LENGTH
    assert earlier < later
    assert earlier.isalnum()
    assert earlier.isascii()
    assert new_run_id(clock.wall, 0) == new_run_id(clock.wall, 2**80)


def test_new_run_id_rejects_times_before_the_epoch() -> None:
    with pytest.raises(ValueError, match="ULID"):
        new_run_id(datetime(1969, 12, 31, tzinfo=UTC), 0)


def two_rows_datasets() -> FakeSource:
    return FakeSource("fake", (RowsDataset("rows"), RowsDataset("more")))


def list_rows_manifest(operation: str, key: str) -> bool:
    return operation == "list" and "/rows/" in key


def get_rows_manifest(operation: str, key: str) -> bool:
    return operation == "get" and "/rows/" in key


def claim_rows(operation: str, key: str) -> bool:
    return operation == "put" and "/rows/" in key and key.endswith("01.json")


def put_rows(operation: str, key: str) -> bool:
    return operation == "put" and "/rows/" in key


def close_rows(operation: str, key: str) -> bool:
    return operation == "put" and key.endswith("0000000002.json")


@pytest.mark.parametrize(
    "broken", [list_rows_manifest, get_rows_manifest, claim_rows, put_rows]
)
def test_lake_errors_fail_only_their_partition(
    lake: PrefixedLake,
    clock: FakeClock,
    broken: Callable[[str, str], bool],
) -> None:
    if broken is get_rows_manifest:
        runner(lake, clock).run(two_rows_datasets(), ["rows"], DAY, DAY)
    seen: list[PartitionResult] = []
    faulty = FaultyLake(lake, broken)
    results = runner(faulty, clock, on_result=seen.append).run(
        two_rows_datasets(), None, DAY, DAY, force=True
    )
    assert [(r.partition.dataset, r.status) for r in results] == [
        ("rows", "failed"),
        ("more", "complete"),
    ]
    assert seen == results
    assert results[0].error is not None
    assert "LakeDownError" in results[0].error


def test_failure_to_mark_failed_is_reported(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    faulty = FaultyLake(lake, close_rows)
    result = runner(faulty, clock).run(rows_source(fail_after=1), None, DAY, DAY)[0]
    assert result.status == "failed"
    assert result.run_id is not None
    assert result.error is not None
    assert "SimulatedFailureError" in result.error
    assert "LakeDownError" in result.error
    assert latest(lake, Partition("fake", "rows", DAY.isoformat())).status == "running"


def test_corrupt_manifest_fails_only_its_partition(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    partition = Partition("fake", "rows", DAY.isoformat())
    lake.put_bytes(paths.manifest_key(partition, 1, 1), b"{not json")
    results = runner(lake, clock).run(two_rows_datasets(), None, DAY, DAY)
    assert [r.status for r in results] == ["failed", "complete"]
    assert results[0].error is not None
    assert "ValidationError" in results[0].error


def test_failed_rerun_keeps_dependents_on_the_last_complete_run(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    rows = RowsDataset("rows")
    source = FakeSource("fake", (rows, DerivedDataset("doubled", upstream_name="rows")))
    first = runner(lake, clock).run(source, ["rows"], DAY, DAY)[0]
    rows.fail_after = 1
    failed = runner(lake, clock).run(source, ["rows"], DAY, DAY, force=True)[0]
    assert failed.status == "failed"
    upstream = latest(lake, Partition("fake", "rows", DAY.isoformat()))
    assert upstream.status == "failed"
    assert upstream.last_complete is not None
    assert upstream.last_complete.run_id == first.run_id
    dependent = runner(lake, clock).run(source, ["doubled"], DAY, DAY)[0]
    assert dependent.status == "complete"
    doubled = latest(lake, Partition("fake", "doubled", DAY.isoformat()))
    assert [r["id"] for r in records_of(lake, doubled)] == [0, 2, 4]


def test_running_rerun_does_not_hide_the_last_complete_run(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    rows = RowsDataset("rows")
    first = runner(lake, clock).run(FakeSource("fake", (rows,)), None, DAY, DAY)[0]
    partition = Partition("fake", "rows", DAY.isoformat())
    store = ManifestStore(lake)
    store.append(
        begin(
            latest(lake, partition),
            Target(partition, 1, "ndjson"),
            "RERUN",
            clock.now(),
        )
    )
    reader = LakeUpstreamReader(lake, "fake", {"rows": rows})
    assert len(list(reader.records("rows", DAY.isoformat()))) == ROWS
    last_complete = latest(lake, partition).last_complete
    assert last_complete is not None
    assert last_complete.run_id == first.run_id


def test_successful_rerun_swaps_the_complete_run(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    rows = RowsDataset("rows")
    source = FakeSource("fake", (rows,))
    runner(lake, clock).run(source, None, DAY, DAY)
    rows.rows = ROWS + 1
    second = runner(lake, clock).run(source, None, DAY, DAY, force=True)[0]
    manifest = latest(lake, Partition("fake", "rows", DAY.isoformat()))
    assert manifest.last_complete is not None
    assert manifest.last_complete.run_id == second.run_id
    reader = LakeUpstreamReader(lake, "fake", {"rows": rows})
    assert len(list(reader.records("rows", DAY.isoformat()))) == ROWS + 1


def test_lookback_rerun_of_upstream_cascades_to_dependents(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    day = date(2026, 12, 9)
    source = FakeSource(
        "fake",
        (
            RowsDataset("rows", lookback_days=1),
            DerivedDataset("doubled", upstream_name="rows"),
        ),
    )
    first = runner(lake, clock).run(source, None, day, day)
    again = runner(lake, clock).run(source, None, day, day)
    assert [(r.partition.dataset, r.status) for r in again] == [
        ("rows", "complete"),
        ("doubled", "complete"),
    ]
    assert again[1].run_id != first[1].run_id
    unrelated = runner(lake, clock).run(source, ["doubled"], day, day)[0]
    assert unrelated.status == "skipped"


def test_lookback_today_uses_the_configured_timezone(lake: PrefixedLake) -> None:
    late_evening_brt = datetime(2026, 12, 11, 1, 0, tzinfo=UTC)
    clock = FakeClock(late_evening_brt)
    source = FakeSource("fake", (RowsDataset("rows", lookback_days=2),))
    results = runner(lake, clock).run(
        source, None, date(2026, 12, 1), date(2026, 12, 1)
    )
    assert [r.partition.key for r in results] == [
        "2026-12-01",
        "2026-12-08",
        "2026-12-09",
    ]
    utc = runner(lake, FakeClock(late_evening_brt), timezone=UTC).run(
        source, None, date(2026, 12, 1), date(2026, 12, 1)
    )
    assert [r.partition.key for r in utc] == ["2026-12-01", "2026-12-09", "2026-12-10"]


def on(day: date) -> TodayFor:
    def today(source: Source, dataset: Dataset, since: date, until: date) -> date:
        return day

    return today


@dataclass
class SnapshotRows(RowsDataset):
    """Rows whose only partition is the clock's day, like a daily snapshot."""

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        if today is None or not since <= today <= until:
            return []
        return [Partition(self.source, self.name, today.isoformat())]


def test_partitions_receive_the_configured_today(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = FakeSource("fake", (SnapshotRows("rows"),))
    fixed = runner(lake, clock, today=on(date(2026, 12, 3)))
    results = fixed.run(source, None, date(2026, 12, 1), date(2026, 12, 5))
    assert [(r.partition.key, r.status) for r in results] == [
        ("2026-12-03", "complete")
    ]
    assert fixed.run(source, None, date(2026, 12, 1), date(2026, 12, 2)) == []


def test_the_default_today_is_the_wall_clock(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = FakeSource("fake", (SnapshotRows("rows"),))
    today = clock.wall.date()
    results = runner(lake, clock).run(source, None, today, today)
    assert [r.partition.key for r in results] == [today.isoformat()]


def test_lookback_window_follows_the_configured_today(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    source = FakeSource("fake", (RowsDataset("rows", lookback_days=2),))
    results = runner(lake, clock, today=on(date(2026, 12, 20))).run(
        source, None, DAY, DAY
    )
    assert [r.partition.key for r in results] == [
        DAY.isoformat(),
        "2026-12-18",
        "2026-12-19",
    ]


def test_lookback_partitions_that_cannot_replay_are_skipped(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    dataset = RowsDataset("rows", lookback_days=2)
    source = FakeSource("fake", (dataset,))
    today = date(2026, 12, 10)

    def replayable(partition: Partition) -> bool:
        return partition.key == "2026-12-09"

    results = runner(lake, clock, today=on(today), replayable=replayable).run(
        source, None, date(2026, 12, 1), date(2026, 12, 1)
    )
    outcome = {r.partition.key: (r.status, r.note) for r in results}
    assert outcome == {
        "2026-12-01": ("complete", None),
        "2026-12-08": ("skipped", NOT_REPLAYABLE),
        "2026-12-09": ("complete", None),
    }
    assert dataset.fetched == ["2026-12-01", "2026-12-09"]
    assert (
        ManifestStore(lake).latest(Partition("fake", "rows", "2026-12-08"), 1) is None
    )
    skipped = next(r for r in results if r.status == "skipped")
    assert skipped.log_record()["note"] == NOT_REPLAYABLE


def test_file_datasets_are_streamed_to_the_lake(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    streamed: list[str] = []

    class StreamingLake(PrefixedLake):
        def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
            streamed.append(key)
            super().put_stream(key, chunks)

    source = FakeSource("fake", (CsvFileDataset("files"),))
    results = runner(StreamingLake(lake.inner, lake.prefix), clock).run(
        source, None, DAY, DAY
    )
    assert [r.status for r in results] == ["complete"]
    assert len(streamed) == 1
    assert streamed[0].endswith("/original")
