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
        paths.manifest_key(PARTITION, 2)
        == "raw/pncp/procurements/v2/2026-11-03/_manifest.json"
    )


def test_monthly_partition() -> None:
    monthly = Partition("receita_cnpj", "company", "2026-11")
    assert paths.manifest_key(monthly, 1).startswith(
        "raw/receita_cnpj/company/v1/2026-11/"
    )


def test_run_prefix_is_under_partition_and_not_manifest() -> None:
    prefix = paths.raw_run_prefix(PARTITION, 1, "RUN1")
    assert not paths.manifest_key(PARTITION, 1).startswith(prefix)


@pytest.mark.parametrize("version", [0, -1])
def test_rejects_bad_schema_version(version: int) -> None:
    with pytest.raises(ValueError, match="schema_version"):
        paths.manifest_key(PARTITION, version)


@pytest.mark.parametrize("run_id", ["", "a/b", "..", "x y", "ÀÉ", "٣"])
def test_rejects_bad_run_id(run_id: str) -> None:
    with pytest.raises(ValueError, match="run_id"):
        paths.raw_run_prefix(PARTITION, 1, run_id)
