"""Manifest tests: append-only versions, history and conflicts."""

from datetime import UTC, datetime

import pytest
from fake_source.lake import PrefixedLake
from lume_common.types import Partition
from lume_ingest import contract
from lume_ingest.manifest import (
    ManifestConflictError,
    ManifestStore,
    Target,
    begin,
    complete,
    fail,
)
from lume_lake import paths

PARTITION = Partition("fake", "rows", "2026-11-03")
TARGET = Target(PARTITION, 1, "ndjson")
START = datetime(2026, 11, 3, tzinfo=UTC)
END = datetime(2026, 11, 3, 1, tzinfo=UTC)
RECORDS = 5


def test_contract_reexports_the_shared_partition() -> None:
    assert contract.Partition is Partition


def test_versions_track_attempts_and_keep_history() -> None:
    first = begin(None, TARGET, "RUNA", START)
    assert (first.sequence, first.status, first.runs) == (1, "running", ())
    failed = fail(first, END, "boom")
    assert (failed.sequence, failed.status, failed.error) == (2, "failed", "boom")
    second = begin(failed, TARGET, "RUNB", END)
    assert second.sequence == failed.sequence + 1
    assert [(r.run_id, r.status) for r in second.runs] == [("RUNA", "failed")]
    done = complete(second, END, RECORDS, ["k1"])
    assert done.is_complete
    assert (done.latest_run_id, done.record_count, done.files) == (
        "RUNB",
        RECORDS,
        ("k1",),
    )
    assert done.target == TARGET


def test_store_appends_and_reads_the_highest_version(lake: PrefixedLake) -> None:
    store = ManifestStore(lake)
    assert store.latest(PARTITION, 1) is None
    claim = begin(None, TARGET, "RUNA", START)
    store.append(claim)
    store.append(complete(claim, END, RECORDS, []))
    latest = store.latest(PARTITION, 1)
    assert latest is not None
    assert (latest.sequence, latest.status) == (2, "complete")
    assert [m.sequence for m in store.history(PARTITION, 1)] == [1, 2]
    assert lake.list(paths.manifest_prefix(PARTITION, 1)) == [
        paths.manifest_key(PARTITION, 1, 1),
        paths.manifest_key(PARTITION, 1, 2),
    ]


def test_second_writer_of_a_version_gets_a_conflict(lake: PrefixedLake) -> None:
    store = ManifestStore(lake)
    store.append(begin(None, TARGET, "RUNA", START))
    with pytest.raises(ManifestConflictError):
        store.append(begin(None, TARGET, "RUNB", START))
    latest = store.latest(PARTITION, 1)
    assert latest is not None
    assert latest.latest_run_id == "RUNA"


def test_retrying_the_same_version_is_not_a_conflict(lake: PrefixedLake) -> None:
    store = ManifestStore(lake)
    claim = begin(None, TARGET, "RUNA", START)
    store.append(claim)
    store.append(claim)
    assert len(store.history(PARTITION, 1)) == 1


def test_foreign_keys_under_the_manifest_folder_are_ignored(
    lake: PrefixedLake,
) -> None:
    lake.put_bytes(paths.manifest_prefix(PARTITION, 1) + "notes.txt", b"x")
    assert ManifestStore(lake).latest(PARTITION, 1) is None


def test_a_version_stored_under_the_wrong_key_is_rejected(
    lake: PrefixedLake,
) -> None:
    claim = begin(None, TARGET, "RUNA", START)
    lake.put_bytes(
        paths.manifest_key(PARTITION, 1, 2), claim.model_dump_json().encode()
    )
    with pytest.raises(ValueError, match="does not match"):
        ManifestStore(lake).latest(PARTITION, 1)


def test_last_complete_is_carried_until_a_new_run_completes() -> None:
    done = complete(begin(None, TARGET, "RUNA", START), END, RECORDS, ["a"])
    assert done.is_ready
    rerun = begin(done, TARGET, "RUNB", END)
    failed = fail(rerun, END, "boom")
    for version in (rerun, failed):
        assert version.last_complete is not None
        assert (version.last_complete.run_id, version.last_complete.files) == (
            "RUNA",
            ("a",),
        )
    swapped = complete(begin(failed, TARGET, "RUNC", END), END, 1, ["c"])
    assert swapped.last_complete is not None
    assert swapped.last_complete.run_id == "RUNC"
    assert not begin(None, TARGET, "RUNA", START).is_ready
