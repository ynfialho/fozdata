"""Silver releases: run-scoped files and append-only publication records."""

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import pytest
from foz_lake import (
    KeyExistsError,
    KeyNotFoundError,
    current_silver,
    gold_key,
    silver_key,
)
from foz_lake.silver import (
    MAX_RUN_AGE,
    MAX_RUN_AGE_DAYS,
    MIN_GC_AGE_DAYS,
    PUBLISH_ATTEMPTS,
    ULID_DIGITS,
    PublishConflictError,
    SilverRelease,
    StaleRunError,
    check_run_fresh,
    gold_run_prefix,
    is_ulid,
    publish_silver,
    published_key,
    run_files,
    silver_run_prefix,
    ulid_after,
)

ROOT = "tests/r/"
PUBLISHED = "silver/_published/"
NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
TWO_CHECKS = 2


def ulid(number: int) -> str:
    return f"{number:026d}"


def ulid_at(when: datetime, serial: int = 0) -> str:
    value = (int(when.timestamp() * 1000) << 80) | serial
    return "".join(
        ULID_DIGITS[(value >> (5 * shift)) & 31] for shift in range(25, -1, -1)
    )


class Ids:
    def __init__(self) -> None:
        self.count = 0

    def __call__(self) -> str:
        self.count += 1
        return ulid(self.count)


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


class InterleavedLake(MemoryLake):
    """Runs ``meanwhile`` just before a chosen publication record lands."""

    def __init__(self) -> None:
        super().__init__()
        self.meanwhile: Callable[[], object] | None = None

    def put_bytes(self, key: str, data: bytes) -> None:
        hook, self.meanwhile = self.meanwhile, None
        if hook is not None and key.startswith(PUBLISHED):
            hook()
        super().put_bytes(key, data)


def write_run(lake: MemoryLake, run_id: str, *names: str, root: str = "") -> None:
    for name in names:
        lake.put_bytes(f"{root}silver/_runs/{run_id}/{name}.parquet", run_id.encode())


def write_gold(lake: MemoryLake, run_id: str, *names: str, root: str = "") -> None:
    for name in names:
        lake.put_bytes(f"{root}gold/_runs/{run_id}/{name}.parquet", run_id.encode())


def published(lake: MemoryLake, root: str = "") -> SilverRelease:
    release = current_silver(lake, root)
    assert release is not None
    return release


def test_keys_are_run_scoped_and_validated() -> None:
    assert silver_run_prefix("RUN1") == "silver/_runs/RUN1/"
    assert gold_run_prefix("RUN1") == "gold/_runs/RUN1/"
    assert published_key(ulid(1)) == f"{PUBLISHED}{ulid(1)}.json"
    for bad in ("", "a/b", "..", "é"):
        with pytest.raises(ValueError, match="ASCII alphanumeric"):
            silver_run_prefix(bad)
        with pytest.raises(ValueError, match="ASCII alphanumeric"):
            gold_run_prefix(bad)
    for bad in ("PUB1", "", "0" * 25 + "U", "0" * 25 + "a", "0" * 27):
        with pytest.raises(ValueError, match="ULID"):
            published_key(bad)


def test_ulids_are_26_crockford_characters() -> None:
    assert is_ulid("01MA39WKFZT0KFA2TK5REDBXTF")
    assert not is_ulid("01MA39WKFZT0KFA2TK5REDBXTI")
    assert not is_ulid("01ma39wkfzt0kfa2tk5redbxtf")
    assert not is_ulid("backup")


def test_nothing_is_current_before_the_first_publication() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    assert current_silver(lake) is None
    with pytest.raises(KeyNotFoundError, match="pncp/awards"):
        silver_key(lake, "pncp", "awards")


def test_publishing_points_readers_at_the_run_files() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards", "pncp/contracts", root=ROOT)
    lake.put_bytes(f"{ROOT}silver/_runs/RUN1/stray.txt", b"x")
    release = publish_silver(lake, "RUN1", Ids(), ROOT)
    assert release is not None
    assert release == current_silver(lake, ROOT)
    assert release.base is None
    assert silver_key(lake, "pncp", "awards", ROOT) == (
        f"{ROOT}silver/_runs/RUN1/pncp/awards.parquet"
    )
    record = json.loads(lake.get_bytes(f"{ROOT}{PUBLISHED}{ulid(1)}.json"))
    assert record["run_id"] == "RUN1"
    assert record["base"] is None
    assert sorted(record["files"]) == ["pncp/awards", "pncp/contracts"]


def test_a_narrower_run_keeps_the_other_datasets_of_the_last_release() -> None:
    lake = MemoryLake()
    ids = Ids()
    write_run(lake, "RUN1", "pncp/awards", "pncp/contracts")
    publish_silver(lake, "RUN1", ids)
    write_run(lake, "RUN2", "pncp/awards")
    second = publish_silver(lake, "RUN2", ids)
    assert second is not None
    assert second.base == ulid(1)
    assert silver_key(lake, "pncp", "awards").startswith("silver/_runs/RUN2/")
    assert silver_key(lake, "pncp", "contracts").startswith("silver/_runs/RUN1/")
    assert lake.list(PUBLISHED) == [
        f"{PUBLISHED}{ulid(1)}.json",
        f"{PUBLISHED}{ulid(2)}.json",
    ]


def test_an_unpublished_run_is_never_current() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    publish_silver(lake, "RUN1", Ids())
    write_run(lake, "RUN2", "pncp/awards")
    assert silver_key(lake, "pncp", "awards") == (
        "silver/_runs/RUN1/pncp/awards.parquet"
    )


def test_a_run_without_files_publishes_nothing() -> None:
    lake = MemoryLake()
    assert publish_silver(lake, "RUN1", Ids()) is None
    assert not lake.objects


def test_run_files_maps_only_source_dataset_parquet() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards", "deep/a/b", "flat")
    assert run_files(lake, "RUN1") == {
        "pncp/awards": "silver/_runs/RUN1/pncp/awards.parquet"
    }


@pytest.mark.parametrize(
    "name",
    [
        "backup.json",
        "PUB1.json",
        "ZZZZZZZZZZZZZZZZZZZZZZZZZZ.txt",
        "zzzzzzzzzzzzzzzzzzzzzzzzzz.json",
        f"sub/{ulid(9)}.json",
    ],
)
def test_keys_that_are_not_ulid_records_are_ignored(name: str) -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    publish_silver(lake, "RUN1", Ids())
    lake.put_bytes(f"{PUBLISHED}{name}", b"not a record")
    assert published(lake).publish_id == ulid(1)


@pytest.mark.parametrize(
    "record",
    [
        b"not json",
        b"[]",
        b'{"run_id": "R"}',
        b'{"files": [1]}',
        b'{"publish_id": "00000000000000000000000001", "run_id": "R", "files": {}}',
    ],
)
def test_a_malformed_newest_record_is_skipped(
    record: bytes, caplog: pytest.LogCaptureFixture
) -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    publish_silver(lake, "RUN1", Ids())
    lake.put_bytes(f"{PUBLISHED}{ulid(9)}.json", record)
    assert published(lake).publish_id == ulid(1)
    assert f"{ulid(9)}.json" in caplog.text
    write_run(lake, "RUN2", "pncp/contracts")
    release = publish_silver(lake, "RUN2", Ids())
    assert release is not None
    assert release.publish_id == ulid_after(ulid(9))
    assert release.base == ulid(1)
    assert set(published(lake).files) == {"pncp/awards", "pncp/contracts"}


def test_only_malformed_records_read_as_nothing_published() -> None:
    lake = MemoryLake()
    lake.put_bytes(f"{PUBLISHED}{ulid(9)}.json", b"not json")
    assert current_silver(lake) is None


def test_a_publication_record_is_never_replaced() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    lake.put_bytes(f"{PUBLISHED}{ulid(1)}.json", b"{}")
    release = publish_silver(lake, "RUN1", lambda: ulid(1))
    assert release is not None
    assert release.publish_id == ulid(2)
    assert lake.get_bytes(f"{PUBLISHED}{ulid(1)}.json") == b"{}"


def test_ulid_after_counts_in_crockford_base32() -> None:
    assert ulid_after(ulid(1)) == ulid(2)
    assert ulid_after("0" * 25 + "9") == "0" * 25 + "A"
    assert ulid_after("0" * 25 + "Z") == "0" * 24 + "10"
    with pytest.raises(ValueError, match="largest"):
        ulid_after("Z" * 26)
    with pytest.raises(ValueError, match="not a ULID"):
        ulid_after("PUB1")


def concurrent_lake() -> tuple[InterleavedLake, Ids]:
    lake = InterleavedLake()
    ids = Ids()
    write_run(lake, "RUN0", "pncp/awards", "pncp/contracts")
    publish_silver(lake, "RUN0", ids)
    write_run(lake, "RUNA", "pncp/awards")
    write_run(lake, "RUNB", "pncp/contracts")
    return lake, ids


def assert_both_runs_are_current(lake: MemoryLake) -> None:
    files = published(lake).files
    assert files == {
        "pncp/awards": "silver/_runs/RUNA/pncp/awards.parquet",
        "pncp/contracts": "silver/_runs/RUNB/pncp/contracts.parquet",
    }


def test_a_publish_that_lands_first_but_older_merges_again() -> None:
    lake, ids = concurrent_lake()
    lake.meanwhile = lambda: publish_silver(lake, "RUNB", ids)
    release = publish_silver(lake, "RUNA", ids)
    assert release is not None
    assert release.base == ulid(3)
    assert_both_runs_are_current(lake)


def test_a_publish_that_missed_an_older_record_merges_again() -> None:
    lake, ids = concurrent_lake()
    a_id = ids()

    def a_lands() -> None:
        record = SilverRelease(
            publish_id=a_id,
            run_id="RUNA",
            files={
                "pncp/awards": "silver/_runs/RUNA/pncp/awards.parquet",
                "pncp/contracts": "silver/_runs/RUN0/pncp/contracts.parquet",
            },
            base=ulid(1),
        )
        lake.put_bytes(published_key(a_id), record.to_json())

    lake.meanwhile = a_lands
    release = publish_silver(lake, "RUNB", ids)
    assert release is not None
    assert release.base == a_id
    assert_both_runs_are_current(lake)


class RacingLake(MemoryLake):
    """After every publication record, a rival record that missed it appears."""

    def __init__(self, objects: dict[str, bytes], ids: Ids) -> None:
        super().__init__()
        self.objects = objects
        self.ids = ids

    def put_bytes(self, key: str, data: bytes) -> None:
        super().put_bytes(key, data)
        if key.startswith(PUBLISHED):
            rival = SilverRelease(self.ids(), "RUNX", {}, base=ulid(1))
            super().put_bytes(published_key(rival.publish_id), rival.to_json())


def test_endless_races_give_up() -> None:
    lake, ids = concurrent_lake()
    racing = RacingLake(lake.objects, ids)
    with pytest.raises(PublishConflictError, match="RUNA"):
        publish_silver(racing, "RUNA", ids)
    assert len(racing.list(PUBLISHED)) == 1 + 2 * PUBLISH_ATTEMPTS


def test_ids_lower_than_the_newest_record_still_publish_both_runs() -> None:
    lake, _ = concurrent_lake()
    newest = SilverRelease(ulid(7), "RUN0", published(lake).files, base=ulid(1))
    lake.put_bytes(published_key(ulid(7)), newest.to_json())

    def same_millisecond() -> str:
        return ulid(3)

    lake.meanwhile = lambda: publish_silver(lake, "RUNB", same_millisecond)
    release = publish_silver(lake, "RUNA", same_millisecond)
    assert release is not None
    assert_both_runs_are_current(lake)
    ids = [
        key.removeprefix(PUBLISHED).removesuffix(".json")
        for key in lake.list(PUBLISHED)
    ]
    assert ids == sorted(ids)
    assert all(found > ulid(7) for found in ids if found not in {ulid(1), ulid(7)})
    assert published(lake).publish_id == ids[-1]


def test_gold_files_of_a_run_publish_with_its_silver() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards", root=ROOT)
    write_gold(lake, "RUN1", "awards", "company", "deep/x", root=ROOT)
    assert run_files(lake, "RUN1", ROOT) == {
        "pncp/awards": "silver/_runs/RUN1/pncp/awards.parquet",
        "gold/awards": "gold/_runs/RUN1/awards.parquet",
        "gold/company": "gold/_runs/RUN1/company.parquet",
    }
    with pytest.raises(KeyNotFoundError, match="gold file for awards"):
        gold_key(lake, "awards", ROOT)
    publish_silver(lake, "RUN1", Ids(), ROOT)
    assert gold_key(lake, "awards", ROOT) == f"{ROOT}gold/_runs/RUN1/awards.parquet"
    assert silver_key(lake, "pncp", "awards", ROOT) == (
        f"{ROOT}silver/_runs/RUN1/pncp/awards.parquet"
    )
    with pytest.raises(KeyNotFoundError, match="gold file for sanctions"):
        gold_key(lake, "sanctions", ROOT)


def test_gold_only_runs_publish_and_keep_the_base_silver() -> None:
    lake = MemoryLake()
    ids = Ids()
    write_run(lake, "RUN1", "pncp/awards")
    publish_silver(lake, "RUN1", ids)
    write_gold(lake, "RUN2", "awards")
    release = publish_silver(lake, "RUN2", ids)
    assert release is not None
    assert release.files == {
        "pncp/awards": "silver/_runs/RUN1/pncp/awards.parquet",
        "gold/awards": "gold/_runs/RUN2/awards.parquet",
    }


def test_a_silver_source_named_gold_is_refused() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "gold/awards")
    with pytest.raises(ValueError, match="clashes"):
        run_files(lake, "RUN1")


def test_a_run_two_days_old_is_refused() -> None:
    lake = MemoryLake()
    run_id = ulid_at(NOW - MAX_RUN_AGE)
    write_gold(lake, run_id, "awards")
    with pytest.raises(StaleRunError, match=f"run {run_id} started 48.0 hours ago"):
        publish_silver(lake, run_id, Ids(), now=lambda: NOW)
    assert current_silver(lake) is None


def test_a_run_just_under_two_days_old_publishes() -> None:
    lake = MemoryLake()
    run_id = ulid_at(NOW - MAX_RUN_AGE + timedelta(seconds=1))
    write_gold(lake, run_id, "awards")
    release = publish_silver(lake, run_id, Ids(), now=lambda: NOW)
    assert release is not None
    assert release.run_id == run_id


def test_the_limit_is_checked_again_before_the_record_is_written() -> None:
    lake = MemoryLake()
    run_id = ulid_at(NOW - MAX_RUN_AGE + timedelta(minutes=1))
    write_gold(lake, run_id, "awards")
    times = iter([NOW, NOW + timedelta(minutes=2)])
    with pytest.raises(StaleRunError, match=f"run {run_id} started"):
        publish_silver(lake, run_id, Ids(), now=lambda: next(times))
    assert current_silver(lake) is None
    assert not any(key.startswith(PUBLISHED) for key in lake.objects)


def test_a_retry_after_a_record_landed_never_raises_stale() -> None:
    lake, ids = concurrent_lake()
    run_id = ulid_at(NOW - MAX_RUN_AGE + timedelta(minutes=1))
    write_run(lake, run_id, "pncp/awards")
    calls: list[int] = []

    def clock() -> datetime:
        calls.append(1)
        return NOW if len(calls) <= TWO_CHECKS else NOW + timedelta(days=1)

    lake.meanwhile = lambda: publish_silver(lake, "RUNB", ids)
    release = publish_silver(lake, run_id, ids, now=clock)
    assert release is not None
    assert release.run_id == run_id
    assert len(calls) == TWO_CHECKS
    assert published(lake).run_id == run_id


def test_the_gc_minimum_leaves_a_day_over_the_publish_limit() -> None:
    assert MIN_GC_AGE_DAYS == MAX_RUN_AGE_DAYS + 1


def test_a_run_without_a_start_time_is_not_judged() -> None:
    check_run_fresh("RUN1", NOW)
    check_run_fresh(ulid_at(NOW + timedelta(days=3)), NOW)
