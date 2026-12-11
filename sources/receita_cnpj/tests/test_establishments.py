"""Establishments: parsing of the Estabelecimentos shards."""

import io
from collections.abc import Callable
from datetime import date
from typing import Any

import pytest
from lume_source_receita_cnpj.establishments import COLUMNS

SAMPLE_ROWS = 1000
COLUMN_COUNT = 30
Dataset = Callable[[str], Any]


def test_parse_sample(sample: Callable[[str], bytes], dataset: Dataset) -> None:
    records = list(
        dataset("establishments").parse(io.BytesIO(sample("establishments")))
    )
    assert len(records) == SAMPLE_ROWS
    keys = {(r["cnpj_basico"], r["cnpj_ordem"], r["cnpj_dv"]) for r in records}
    assert len(keys) == SAMPLE_ROWS
    assert set(records[0]) == set(COLUMNS)
    assert len(COLUMNS) == COLUMN_COUNT
    assert all(r["uf"] for r in records)


def test_file_dataset_without_lookback(dataset: Dataset) -> None:
    assert dataset("establishments").raw_format == "file"
    assert dataset("establishments").lookback_days == 0


def test_fetch_is_not_implemented(dataset: Dataset) -> None:
    with pytest.raises(NotImplementedError):
        dataset("establishments").fetch(None, None, None)


def test_partitions_are_months(dataset: Dataset) -> None:
    partitions = dataset("establishments").partitions(
        date(2026, 11, 1), date(2026, 11, 1)
    )
    assert [(p.dataset, p.key) for p in partitions] == [("establishments", "2026-11")]


def test_parse_strips_a_trailing_personal_id_from_trade_name(
    dataset: Dataset,
    make_archive: Callable[[dict[str, bytes]], bytes],
    make_shard: Callable[..., bytes],
) -> None:
    cells = [""] * COLUMN_COUNT
    cells[4] = "BAR DO ZE 12345678901"
    row = ";".join(f'"{c}"' for c in cells) + "\n"
    shard = make_shard(("x.ESTABELE", row.encode("latin-1")))
    names = [f"Estabelecimentos{i}.zip" for i in range(10)]
    archive = make_archive(dict.fromkeys(names, shard))
    records = list(dataset("establishments").parse(io.BytesIO(archive)))
    assert {r["nome_fantasia"] for r in records} == {"BAR DO ZE"}
