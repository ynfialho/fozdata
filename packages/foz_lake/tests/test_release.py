"""Release keys: the writes and deletes foz_lake.release allows and refuses."""

from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

import pytest
from foz_lake import KeyExistsError, release
from foz_lake.history import BATCHES, batch_record_key
from foz_lake.retention import GcPlan, LakeObject, RunFolders, RunLake, sweep
from foz_lake.silver import (
    SILVER_PUBLISHED,
    ULID_DIGITS,
    gold_run_prefix,
    is_ulid,
    published_key,
    silver_run_prefix,
    ulid_after,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

ROOT = "tests/release/"
RUN = "0" * 25 + "1"
BATCH = "0" * 25 + "2"
RECORD = b"{}"


class MemoryLake:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_bytes(self, key: str, data: bytes) -> None:
        if key in self.objects:
            raise KeyExistsError(key)
        self.objects[key] = data


def run_lake(errors: list[dict[str, str]] | None = None) -> tuple[RunLake, MagicMock]:
    s3 = MagicMock()
    s3.delete_objects.return_value = {"Errors": errors or []}
    return RunLake("lake", cast("S3Client", s3)), s3


def plan_for(*keys: str) -> GcPlan:
    objects = tuple(LakeObject(key, 1) for key in keys)
    return GcPlan(
        root=ROOT,
        newest=RUN,
        releases=(RUN,),
        doomed=(RunFolders(RUN, objects),),
        kept={},
    )


def test_prefixes_are_the_ones_silver_and_history_read() -> None:
    assert SILVER_PUBLISHED == release.SILVER_PUBLISHED
    assert silver_run_prefix(RUN).startswith(release.SILVER_RUNS)
    assert gold_run_prefix(RUN).startswith(release.GOLD_RUNS)
    assert BATCHES == release.BATCHES


def test_ulid_pattern_agrees_with_is_ulid() -> None:
    assert len(ULID_DIGITS) == len(set(ULID_DIGITS))
    for value in (RUN, "01MA39WKFZT0KFA2TK5REDBXTF", ulid_after(RUN)):
        assert is_ulid(value)
        assert release.PUBLISHED_KEY.fullmatch(f"{SILVER_PUBLISHED}{value}.json")
    for value in ("0" * 25 + "U", "0" * 25 + "a", "0" * 27, "0" * 25):
        assert not is_ulid(value)
        assert not release.PUBLISHED_KEY.fullmatch(f"{SILVER_PUBLISHED}{value}.json")


def test_a_publication_is_written_under_the_root() -> None:
    lake = MemoryLake()
    release.put_publication(lake, published_key(RUN), RECORD, ROOT)
    assert lake.objects == {f"{ROOT}silver/_published/{RUN}.json": RECORD}


def test_a_publication_is_written_without_a_root() -> None:
    lake = MemoryLake()
    release.put_publication(lake, published_key(RUN), RECORD)
    assert lake.objects == {f"silver/_published/{RUN}.json": RECORD}


def test_a_taken_publication_key_raises_what_the_lake_raises() -> None:
    lake = MemoryLake()
    release.put_publication(lake, published_key(RUN), RECORD)
    with pytest.raises(KeyExistsError):
        release.put_publication(lake, published_key(RUN), RECORD)


@pytest.mark.parametrize(
    "key",
    [
        "",
        f"silver/_published/{RUN}",
        "silver/_published/not-a-ulid.json",
        f"silver/_published/{RUN}.json.tmp",
        f"silver/_published/x/{RUN}.json",
        f"{ROOT}silver/_published/{RUN}.json",
        f"gold/_batches/awards/{BATCH}.json",
        f"silver/_runs/{RUN}/x.parquet",
        f"staging/awards/{BATCH}.parquet",
    ],
)
def test_a_publication_outside_its_layout_is_refused(key: str) -> None:
    lake = MemoryLake()
    with pytest.raises(release.ForbiddenKeyError, match="release record key"):
        release.put_publication(lake, key, RECORD, ROOT)
    assert lake.objects == {}


def test_a_batch_record_is_written_under_the_root() -> None:
    lake = MemoryLake()
    release.put_batch_record(lake, batch_record_key("awards", BATCH), RECORD, ROOT)
    assert lake.objects == {f"{ROOT}gold/_batches/awards/{BATCH}.json": RECORD}


@pytest.mark.parametrize(
    "key",
    [
        "",
        f"gold/_batches/{BATCH}.json",
        f"gold/_batches/Awards/{BATCH}.json",
        f"gold/_batches/awards/{BATCH}.parquet",
        "gold/_batches/awards/not-a-ulid.json",
        f"gold/_batches/awards/x/{BATCH}.json",
        f"silver/_published/{RUN}.json",
        f"history/awards/{BATCH}.json",
    ],
)
def test_a_batch_record_outside_its_layout_is_refused(key: str) -> None:
    lake = MemoryLake()
    with pytest.raises(release.ForbiddenKeyError, match="release record key"):
        release.put_batch_record(lake, key, RECORD, ROOT)
    assert lake.objects == {}


def test_run_objects_are_deleted_in_one_call_with_their_keys() -> None:
    lake, s3 = run_lake()
    keys = [
        f"{ROOT}{silver_run_prefix(RUN)}pncp/procurements.parquet",
        f"{ROOT}{gold_run_prefix(RUN)}awards.parquet",
    ]
    assert sweep(lake, plan_for(*keys)) == len(keys)
    assert s3.delete_objects.call_count == 1
    assert s3.delete_objects.call_args.kwargs == {
        "Bucket": "lake",
        "Delete": {"Objects": [{"Key": key} for key in keys], "Quiet": True},
    }


@pytest.mark.parametrize(
    "key",
    [
        f"{ROOT}bronze/pncp/{RUN}/part.parquet",
        f"{ROOT}silver/_published/{RUN}.json",
        f"{ROOT}gold/_batches/awards/{BATCH}.json",
        f"{ROOT}silver/_runs/manual/x.parquet",
        f"silver/_runs/{RUN}/x.parquet",
        f"other/{ROOT}silver/_runs/{RUN}/x.parquet",
    ],
)
def test_a_key_outside_the_run_folders_removes_nothing(key: str) -> None:
    lake, s3 = run_lake()
    inside = f"{ROOT}silver/_runs/{RUN}/x.parquet"
    with pytest.raises(release.ForbiddenKeyError, match="refusing to delete"):
        sweep(lake, plan_for(inside, key))
    assert s3.delete_objects.call_count == 0


def test_a_lake_error_on_a_run_folder_key_raises() -> None:
    lake, _ = run_lake([{"Key": "k", "Code": "AccessDenied"}])
    with pytest.raises(RuntimeError, match="refused to delete 1 objects"):
        sweep(lake, plan_for(f"{ROOT}silver/_runs/{RUN}/x.parquet"))
