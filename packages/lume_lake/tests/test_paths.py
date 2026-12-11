"""Tests for lake key layout."""

import pytest
from lume_common.types import Partition
from lume_lake import paths

PARTITION = Partition("pncp", "procurements", "2026-11-03")


def test_raw_run_prefix() -> None:
    assert (
        paths.raw_run_prefix(PARTITION, 1, "01JABCDEF")
        == "raw/pncp/procurements/v1/2026-11-03/01JABCDEF/"
    )


def test_manifest_key() -> None:
    assert (
        paths.manifest_key(PARTITION, 2, 7)
        == "raw/pncp/procurements/v2/2026-11-03/_manifest/0000000007.json"
    )


def test_manifest_prefix_holds_every_version() -> None:
    prefix = paths.manifest_prefix(PARTITION, 1)
    assert prefix == "raw/pncp/procurements/v1/2026-11-03/_manifest/"
    assert paths.manifest_key(PARTITION, 1, 1).startswith(prefix)


def test_manifest_keys_sort_like_their_sequence() -> None:
    keys = [paths.manifest_key(PARTITION, 1, n) for n in (1, 2, 10, 100)]
    assert sorted(keys) == keys


@pytest.mark.parametrize("sequence", [0, -1, paths.MAX_SEQUENCE + 1])
def test_rejects_bad_manifest_sequence(sequence: int) -> None:
    with pytest.raises(ValueError, match="sequence"):
        paths.manifest_key(PARTITION, 1, sequence)


def test_manifest_sequence_round_trips() -> None:
    sequence = 42
    assert (
        paths.manifest_sequence(paths.manifest_key(PARTITION, 1, sequence)) == sequence
    )


@pytest.mark.parametrize(
    "key",
    [
        "raw/x/_manifest/0000000000.json",
        "raw/x/_manifest/12.json",
        "raw/x/_manifest/000000001a.json",
        "raw/x/_manifest/0000000001.tmp",
        "raw/x/_manifest/" + "\u0661" * 10 + ".json",
    ],
)
def test_manifest_sequence_ignores_foreign_keys(key: str) -> None:
    assert paths.manifest_sequence(key) is None


def test_monthly_partition() -> None:
    monthly = Partition("receita_cnpj", "company", "2026-11")
    assert paths.manifest_key(monthly, 1, 1).startswith(
        "raw/receita_cnpj/company/v1/2026-11/"
    )


def test_run_prefix_is_under_partition_and_not_manifest() -> None:
    prefix = paths.raw_run_prefix(PARTITION, 1, "RUN1")
    assert not paths.manifest_key(PARTITION, 1, 1).startswith(prefix)
    assert not prefix.startswith(paths.manifest_prefix(PARTITION, 1))


@pytest.mark.parametrize("version", [0, -1])
def test_rejects_bad_schema_version(version: int) -> None:
    with pytest.raises(ValueError, match="schema_version"):
        paths.manifest_key(PARTITION, version, 1)


@pytest.mark.parametrize("run_id", ["", "a/b", "..", "x y", "ÀÉ", "٣"])
def test_rejects_bad_run_id(run_id: str) -> None:
    with pytest.raises(ValueError, match="run_id"):
        paths.raw_run_prefix(PARTITION, 1, run_id)
