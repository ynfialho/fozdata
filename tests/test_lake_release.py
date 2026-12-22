"""foz_lake.release refuses to delete a key outside the run folders itself."""

from unittest.mock import MagicMock

import pytest
from foz_lake import release

ROOT = "tests/lake-release/"
ULID = "0" * 25 + "1"


def run_key(prefix: str) -> str:
    return f"{ROOT}{prefix}/_runs/{ULID}/pncp/procurements.parquet"


@pytest.mark.parametrize(
    "key",
    [
        f"{ROOT}silver/_published/{ULID}.json",
        f"{ROOT}gold/_batches/awards/{ULID}.json",
        f"{ROOT}silver/_runs/manual/x.parquet",
        f"{ROOT}bronze/pncp/{ULID}/part.parquet",
        f"silver/_runs/{ULID}/x.parquet",
    ],
)
def test_a_key_outside_the_run_folders_is_refused_before_any_call(key: str) -> None:
    s3 = MagicMock()
    with pytest.raises(release.ForbiddenKeyError, match="refusing to delete"):
        release.delete_run_objects(s3, "lake", [run_key("silver"), key], ROOT)
    assert s3.delete_objects.call_count == 0


def test_run_folder_keys_are_deleted_in_one_call() -> None:
    s3 = MagicMock()
    s3.delete_objects.return_value = {}
    keys = [run_key("silver"), run_key("gold")]
    release.delete_run_objects(s3, "lake", keys, ROOT)
    assert s3.delete_objects.call_count == 1
    assert s3.delete_objects.call_args.kwargs == {
        "Bucket": "lake",
        "Delete": {"Objects": [{"Key": key} for key in keys], "Quiet": True},
    }
