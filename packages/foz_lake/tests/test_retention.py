"""Lake retention: which run folders go, and the guard on what may be deleted."""

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta

import pytest
from foz_common.settings import Settings
from foz_lake import KeyExistsError, KeyNotFoundError
from foz_lake.retention import (
    REFERENCED,
    YOUNG,
    ForbiddenKeyError,
    GcPlan,
    GcRefusedError,
    LakeObject,
    RunFolders,
    RunLake,
    check_run_keys,
    plan_gc,
    sweep,
)
from foz_lake.silver import (
    MAX_RUN_AGE,
    MIN_GC_AGE_DAYS,
    ULID_DIGITS,
    SilverRelease,
    publish_silver,
    published_key,
    ulid_time,
)
from interleave import BEFORE_RECORD, Interleaved

NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
ROOT = "tests/gc/"
RUN_BYTES = 5
RUN_OBJECTS = 2


def ulid_at(when: datetime, serial: int = 0) -> str:
    value = (int(when.timestamp() * 1000) << 80) | serial
    return "".join(
        ULID_DIGITS[(value >> (5 * shift)) & 31] for shift in range(25, -1, -1)
    )


def days_ago(days: int, serial: int = 0) -> str:
    return ulid_at(NOW - timedelta(days=days), serial)


class MemoryLake:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    def put_bytes(self, key: str, data: bytes) -> None:
        if key in self.data:
            raise KeyExistsError(key)
        self.data[key] = data

    def get_bytes(self, key: str) -> bytes:
        if key not in self.data:
            raise KeyNotFoundError(key)
        return self.data[key]

    def list(self, prefix: str) -> list[str]:
        return sorted(key for key in self.data if key.startswith(prefix))

    def objects(self, prefix: str) -> Sequence[LakeObject]:
        return [LakeObject(key, len(self.data[key])) for key in self.list(prefix)]


def write_run(lake: MemoryLake | RunLake, run_id: str, root: str = "") -> None:
    lake.put_bytes(f"{root}silver/_runs/{run_id}/pncp/procurements.parquet", b"ab")
    lake.put_bytes(f"{root}gold/_runs/{run_id}/awards.parquet", b"abc")


def publish(
    lake: MemoryLake | RunLake, publish_id: str, run_id: str, root: str = ""
) -> None:
    release = SilverRelease(
        publish_id=publish_id,
        run_id=run_id,
        files={
            "pncp/procurements": f"silver/_runs/{run_id}/pncp/procurements.parquet",
            "gold/awards": f"gold/_runs/{run_id}/awards.parquet",
        },
    )
    lake.put_bytes(f"{root}{published_key(publish_id)}", release.to_json())


def history(lake: MemoryLake | RunLake, ages: list[int], root: str = "") -> list[str]:
    runs = [days_ago(age, index) for index, age in enumerate(ages)]
    for index, run_id in enumerate(runs):
        write_run(lake, run_id, root)
        publish(lake, days_ago(ages[index], 1000 + index), run_id, root)
    return runs


def test_ulid_time_reads_the_millisecond_prefix() -> None:
    assert ulid_time(ulid_at(NOW, 12345)) == NOW
    with pytest.raises(ValueError, match="not a ULID"):
        ulid_time("run-1")


def test_old_unreferenced_runs_are_doomed() -> None:
    lake = MemoryLake()
    runs = history(lake, [40, 30, 20, 10, 9])
    plan = plan_gc(lake, NOW, keep_releases=3, min_age_days=7)
    assert [run.run_id for run in plan.doomed] == runs[:2]
    assert plan.kept == dict.fromkeys(runs[2:], REFERENCED)
    assert plan.object_count == RUN_OBJECTS * len(plan.doomed)
    assert plan.size == RUN_BYTES * len(plan.doomed)
    assert plan.newest == days_ago(9, 1004)
    assert plan.releases == (days_ago(9, 1004), days_ago(10, 1003), days_ago(20, 1002))


def test_young_runs_are_kept_published_or_not() -> None:
    lake = MemoryLake()
    runs = history(lake, [40, 30])
    failed = days_ago(3, 7)
    write_run(lake, failed)
    plan = plan_gc(lake, NOW, keep_releases=1, min_age_days=45)
    assert plan.kept == {runs[0]: YOUNG, runs[1]: REFERENCED, failed: YOUNG}
    assert plan.doomed == ()


def test_old_failed_runs_that_were_never_published_are_doomed() -> None:
    lake = MemoryLake()
    runs = history(lake, [20])
    failed = days_ago(15, 7)
    write_run(lake, failed)
    plan = plan_gc(lake, NOW, keep_releases=3, min_age_days=7)
    assert [run.run_id for run in plan.doomed] == [failed]
    assert plan.kept == {runs[0]: REFERENCED}


def test_a_run_counts_as_referenced_through_any_file() -> None:
    lake = MemoryLake()
    old, new = days_ago(30, 1), days_ago(20, 2)
    write_run(lake, old)
    write_run(lake, new)
    release = SilverRelease(
        publish_id=days_ago(20, 3),
        run_id=new,
        files={
            "pncp/procurements": f"silver/_runs/{new}/pncp/procurements.parquet",
            "gold/awards": f"gold/_runs/{old}/awards.parquet",
        },
    )
    lake.put_bytes(published_key(release.publish_id), release.to_json())
    plan = plan_gc(lake, NOW, keep_releases=1, min_age_days=7)
    assert plan.doomed == ()
    assert plan.kept == {old: REFERENCED, new: REFERENCED}


def test_malformed_records_do_not_count_towards_keep_releases() -> None:
    lake = MemoryLake()
    runs = history(lake, [40, 30, 20])
    lake.put_bytes(published_key(days_ago(25, 9)), b"{not json")
    plan = plan_gc(lake, NOW, keep_releases=2, min_age_days=7)
    assert [run.run_id for run in plan.doomed] == runs[:1]


def test_refuses_without_any_record() -> None:
    lake = MemoryLake()
    write_run(lake, days_ago(30))
    with pytest.raises(GcRefusedError, match="no publication record"):
        plan_gc(lake, NOW, keep_releases=3, min_age_days=7)


def test_refuses_when_the_newest_record_is_malformed() -> None:
    lake = MemoryLake()
    history(lake, [40, 30])
    lake.put_bytes(published_key(days_ago(1, 9)), b'{"publish_id": "x"}')
    with pytest.raises(GcRefusedError, match="cannot be read"):
        plan_gc(lake, NOW, keep_releases=3, min_age_days=7)


def test_rejects_invalid_limits() -> None:
    lake = MemoryLake()
    with pytest.raises(ValueError, match="keep_releases"):
        plan_gc(lake, NOW, keep_releases=0, min_age_days=7)


@pytest.mark.parametrize("age", [0, -1, 1, 2])
def test_rejects_a_minimum_age_below_three_days(age: int) -> None:
    lake = MemoryLake()
    with pytest.raises(GcRefusedError, match="min_age_days must be at least 3"):
        plan_gc(lake, NOW, keep_releases=1, min_age_days=age)


def test_a_run_younger_than_three_days_is_never_doomed() -> None:
    lake = MemoryLake()
    fresh = days_ago(0, 1)
    older = ulid_at(NOW - timedelta(days=3, seconds=1), 2)
    for run_id in (fresh, older):
        for prefix in ("silver", "gold"):
            lake.put_bytes(f"{prefix}/_runs/{run_id}/x.parquet", b"x")
    release = SilverRelease(
        publish_id=days_ago(0, 9), run_id="live", files={"gold/x": "gold/_runs/live/x"}
    )
    lake.put_bytes(published_key(release.publish_id), release.to_json())
    plan = plan_gc(lake, NOW, keep_releases=1, min_age_days=3)
    assert plan.kept[fresh] == YOUNG
    assert [run.run_id for run in plan.doomed] == [older]


def test_non_ulid_folders_are_left_alone_and_reported() -> None:
    lake = MemoryLake()
    history(lake, [40, 30])
    lake.put_bytes("silver/_runs/manual-copy/pncp/x.parquet", b"x")
    lake.put_bytes("gold/_runs/stray.parquet", b"x")
    plan = plan_gc(lake, NOW, keep_releases=1, min_age_days=7)
    assert plan.ignored == ("gold/_runs/stray.parquet", "silver/_runs/manual-copy")
    doomed = [item.key for run in plan.doomed for item in run.objects]
    assert all("manual-copy" not in key and "stray" not in key for key in doomed)


def test_only_run_prefixes_are_considered() -> None:
    lake = MemoryLake()
    runs = history(lake, [40, 30])
    lake.put_bytes(f"bronze/pncp/{runs[0]}/part.parquet", b"x")
    lake.put_bytes(f"history/silver/_runs/{runs[0]}/x.parquet", b"x")
    plan = plan_gc(lake, NOW, keep_releases=1, min_age_days=7)
    doomed = {item.key for run in plan.doomed for item in run.objects}
    assert doomed == {
        f"silver/_runs/{runs[0]}/pncp/procurements.parquet",
        f"gold/_runs/{runs[0]}/awards.parquet",
    }


@pytest.mark.parametrize(
    "key",
    [
        "bronze/pncp/x.parquet",
        "silver/_published/01JF0000000000000000000000.json",
        "silver/_runs/not-a-ulid/x.parquet",
        "silver/_runs/01JF0000000000000000000000",
        "raw/silver/_runs/01JF0000000000000000000000/x.parquet",
        "other/silver/_runs/01JF0000000000000000000000/x.parquet",
    ],
)
def test_check_run_keys_rejects_keys_outside_run_folders(key: str) -> None:
    with pytest.raises(ForbiddenKeyError):
        check_run_keys([key], ROOT)
    with pytest.raises(ForbiddenKeyError):
        check_run_keys([f"{ROOT}{key}"], ROOT)


def test_check_run_keys_accepts_run_folders_under_the_root() -> None:
    check_run_keys(
        [
            f"{ROOT}silver/_runs/01JF0000000000000000000000/pncp/x.parquet",
            f"{ROOT}gold/_runs/01JF0000000000000000000000/x.parquet",
        ],
        ROOT,
    )


@pytest.fixture
def run_lake(lake_settings: Settings) -> RunLake:
    return RunLake.from_settings(lake_settings)


def keys(lake: RunLake, prefix: str) -> set[str]:
    return set(lake.list(prefix))


def test_minio_sweep_deletes_only_doomed_runs(run_lake: RunLake, prefix: str) -> None:
    runs = history(run_lake, [40, 30, 20, 10], prefix)
    young = days_ago(2, 7)
    write_run(run_lake, young, prefix)
    run_lake.put_bytes(f"{prefix}silver/_runs/manual/x.parquet", b"x")
    others = {
        f"{prefix}bronze/pncp/{runs[0]}/part.parquet",
        f"{prefix}raw/pncp/{runs[0]}.json",
        f"{prefix}state/{runs[0]}.json",
        f"{prefix}probe/x",
    }
    for key in others:
        run_lake.put_bytes(key, b"x")
    before = keys(run_lake, prefix)
    plan = plan_gc(run_lake, NOW, keep_releases=2, min_age_days=7, root=prefix)
    assert keys(run_lake, prefix) == before
    assert sweep(run_lake, plan) == RUN_OBJECTS * len(runs[:2])
    gone = {
        f"{prefix}silver/_runs/{run_id}/pncp/procurements.parquet"
        for run_id in runs[:2]
    } | {f"{prefix}gold/_runs/{run_id}/awards.parquet" for run_id in runs[:2]}
    assert keys(run_lake, prefix) == before - gone
    assert others <= keys(run_lake, prefix)
    assert f"{prefix}silver/_runs/manual/x.parquet" in keys(run_lake, prefix)
    assert len(keys(run_lake, f"{prefix}silver/_published/")) == len(runs)


def test_minio_sweep_refuses_a_key_outside_run_folders(
    run_lake: RunLake, prefix: str
) -> None:
    run_id = days_ago(30)
    write_run(run_lake, run_id, prefix)
    outside = f"{prefix}bronze/pncp/part.parquet"
    run_lake.put_bytes(outside, b"x")
    inside = f"{prefix}gold/_runs/{run_id}/awards.parquet"
    plan = GcPlan(
        root=prefix,
        newest=run_id,
        releases=(run_id,),
        doomed=(RunFolders(run_id, (LakeObject(inside, 3), LakeObject(outside, 1))),),
        kept={},
    )
    with pytest.raises(ForbiddenKeyError):
        sweep(run_lake, plan)
    assert run_lake.exists(outside)
    assert run_lake.exists(inside)


def test_minio_sweep_deletes_more_than_one_batch(
    run_lake: RunLake, prefix: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("foz_lake.retention.DELETE_BATCH", 2)
    run_id = days_ago(30)
    names = [f"{prefix}silver/_runs/{run_id}/s/d{index}.parquet" for index in range(5)]
    for name in names:
        run_lake.put_bytes(name, b"x")
    plan = GcPlan(
        root=prefix,
        newest=run_id,
        releases=(run_id,),
        doomed=(RunFolders(run_id, tuple(LakeObject(name, 1) for name in names)),),
        kept={},
    )
    assert sweep(run_lake, plan) == len(names)
    assert keys(run_lake, prefix) == set()


def test_minio_gc_at_the_minimum_age_spares_a_run_that_is_publishing(
    run_lake: RunLake, prefix: str
) -> None:
    old = history(run_lake, [40, 30], prefix)
    in_flight = ulid_at(NOW - MAX_RUN_AGE + timedelta(minutes=1), 5)
    write_run(run_lake, in_flight, prefix)
    swept: list[int] = []

    def collect() -> None:
        plan = plan_gc(
            run_lake,
            NOW,
            keep_releases=1,
            min_age_days=MIN_GC_AGE_DAYS,
            root=prefix,
        )
        assert plan.kept[in_flight] == YOUNG
        swept.append(sweep(run_lake, plan))

    lake = Interleaved(run_lake, prefix)
    lake.at(BEFORE_RECORD, collect)
    release = publish_silver(
        lake, in_flight, lambda: days_ago(0, 2000), prefix, now=lambda: NOW
    )
    lake.assert_all_fired()

    assert swept == [RUN_OBJECTS]
    assert release is not None
    assert release.run_id == in_flight
    assert not keys(run_lake, f"{prefix}silver/_runs/{old[0]}/")
    assert not keys(run_lake, f"{prefix}gold/_runs/{old[0]}/")
    assert {key for key in release.files.values() if in_flight in key} == {
        f"silver/_runs/{in_flight}/pncp/procurements.parquet",
        f"gold/_runs/{in_flight}/awards.parquet",
    }
    assert all(run_lake.exists(f"{prefix}{key}") for key in release.files.values())
