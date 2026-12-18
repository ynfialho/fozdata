"""Silver releases: run-scoped files and append-only publication records."""

import json

import pytest
from foz_lake import KeyExistsError, KeyNotFoundError, current_silver, silver_key
from foz_lake.silver import (
    publish_silver,
    published_key,
    run_files,
    silver_run_prefix,
)

ROOT = "tests/r/"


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


def write_run(lake: MemoryLake, run_id: str, *names: str, root: str = "") -> None:
    for name in names:
        lake.put_bytes(f"{root}silver/_runs/{run_id}/{name}.parquet", run_id.encode())


def test_keys_are_run_scoped_and_validated() -> None:
    assert silver_run_prefix("RUN1") == "silver/_runs/RUN1/"
    assert published_key("PUB1") == "silver/_published/PUB1.json"
    for bad in ("", "a/b", "..", "é"):
        with pytest.raises(ValueError, match="ASCII alphanumeric"):
            silver_run_prefix(bad)
        with pytest.raises(ValueError, match="ASCII alphanumeric"):
            published_key(bad)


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
    release = publish_silver(lake, "RUN1", "PUB1", ROOT)
    assert release is not None
    assert release == current_silver(lake, ROOT)
    assert silver_key(lake, "pncp", "awards", ROOT) == (
        f"{ROOT}silver/_runs/RUN1/pncp/awards.parquet"
    )
    record = json.loads(lake.get_bytes(f"{ROOT}silver/_published/PUB1.json"))
    assert record["run_id"] == "RUN1"
    assert sorted(record["files"]) == ["pncp/awards", "pncp/contracts"]


def test_a_narrower_run_keeps_the_other_datasets_of_the_last_release() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards", "pncp/contracts")
    publish_silver(lake, "RUN1", "PUB1")
    write_run(lake, "RUN2", "pncp/awards")
    publish_silver(lake, "RUN2", "PUB2")
    assert silver_key(lake, "pncp", "awards").startswith("silver/_runs/RUN2/")
    assert silver_key(lake, "pncp", "contracts").startswith("silver/_runs/RUN1/")
    assert lake.list("silver/_published/") == [
        "silver/_published/PUB1.json",
        "silver/_published/PUB2.json",
    ]


def test_an_unpublished_run_is_never_current() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    publish_silver(lake, "RUN1", "PUB1")
    write_run(lake, "RUN2", "pncp/awards")
    assert silver_key(lake, "pncp", "awards") == (
        "silver/_runs/RUN1/pncp/awards.parquet"
    )


def test_a_run_without_files_publishes_nothing() -> None:
    lake = MemoryLake()
    assert publish_silver(lake, "RUN1", "PUB1") is None
    assert not lake.objects


def test_run_files_maps_only_source_dataset_parquet() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards", "deep/a/b", "flat")
    assert run_files(lake, "RUN1") == {
        "pncp/awards": "silver/_runs/RUN1/pncp/awards.parquet"
    }


def test_foreign_keys_under_published_are_ignored() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    publish_silver(lake, "RUN1", "PUB1")
    lake.put_bytes("silver/_published/ZZZ.txt", b"x")
    lake.put_bytes("silver/_published/sub/ZZZ.json", b"x")
    release = current_silver(lake)
    assert release is not None
    assert release.publish_id == "PUB1"


@pytest.mark.parametrize(
    "record", [b"not json", b"[]", b'{"run_id": "R"}', b'{"files": [1]}']
)
def test_a_malformed_record_is_reported(record: bytes) -> None:
    lake = MemoryLake()
    lake.put_bytes("silver/_published/PUB9.json", record)
    with pytest.raises(ValueError, match=r"PUB9\.json is malformed"):
        current_silver(lake)


def test_a_publication_record_is_never_replaced() -> None:
    lake = MemoryLake()
    write_run(lake, "RUN1", "pncp/awards")
    lake.put_bytes("silver/_published/PUB1.json", b"{}")
    with pytest.raises((KeyExistsError, ValueError)):
        publish_silver(lake, "RUN1", "PUB1")
    assert lake.get_bytes("silver/_published/PUB1.json") == b"{}"
