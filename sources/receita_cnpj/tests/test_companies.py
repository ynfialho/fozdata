"""Companies: monthly partitions and parsing of the Empresas shards."""

import io
from collections.abc import Callable
from datetime import date
from typing import Any

import pytest
from lume_ingest.registry import load_sources
from lume_source_receita_cnpj.api import ReceitaFormatError, shard_names
from lume_source_receita_cnpj.companies import COLUMNS

SAMPLE_ROWS = 1000
Dataset = Callable[[str], Any]
Archive = Callable[[dict[str, bytes]], bytes]
Shard = Callable[..., bytes]


def archive_of(make_archive: Archive, make_shard: Shard, content: bytes) -> bytes:
    shard = make_shard(("x.EMPRECSV", content))
    return make_archive(dict.fromkeys(shard_names("Empresas"), shard))


def test_source_is_registered() -> None:
    sources = load_sources()
    assert [d.name for d in sources["receita_cnpj"].datasets] == [
        "companies",
        "establishments",
    ]


def test_partitions_are_months(dataset: Dataset) -> None:
    keys = [
        p.key
        for p in dataset("companies").partitions(date(2026, 11, 20), date(2027, 2, 1))
    ]
    assert keys == ["2026-11", "2026-12", "2027-01", "2027-02"]


def test_partitions_stop_at_the_clock_month(dataset: Dataset) -> None:
    partitions = dataset("companies").partitions(
        date(2026, 11, 20), date(2027, 2, 1), date(2026, 12, 11)
    )
    assert [p.key for p in partitions] == ["2026-11", "2026-12"]


def test_download_keeps_the_original_archive(
    sample: Callable[[str], bytes],
) -> None:
    assert sample("companies")[:2] == b"PK"


def test_parse_sample(sample: Callable[[str], bytes], dataset: Dataset) -> None:
    records = list(dataset("companies").parse(io.BytesIO(sample("companies"))))
    assert len(records) == SAMPLE_ROWS
    assert len({r["cnpj_basico"] for r in records}) == SAMPLE_ROWS
    assert set(records[0]) == set(COLUMNS)
    assert all(r["razao_social"] for r in records)
    assert any(r["capital_social"] is not None for r in records)


def test_parse_maps_empty_to_none_and_decodes_latin_1(
    dataset: Dataset, make_archive: Archive, make_shard: Shard
) -> None:
    row = '"00000000";"A\xc7\xc3O LTDA";"2062";"49";"1000,00";"03";""\n'
    archive = archive_of(make_archive, make_shard, row.encode("latin-1"))
    records = list(dataset("companies").parse(io.BytesIO(archive)))
    assert len(records) == len(shard_names("Empresas"))
    assert records[0] == {
        "cnpj_basico": "00000000",
        "razao_social": "A\xc7\xc3O LTDA",
        "natureza_juridica": "2062",
        "qualificacao_responsavel": "49",
        "capital_social": "1000,00",
        "porte": "03",
        "ente_federativo_responsavel": None,
    }


def test_parse_rejects_missing_shard(
    dataset: Dataset, make_archive: Archive, make_shard: Shard
) -> None:
    shard = make_shard(("x.csv", b""))
    archive = make_archive(dict.fromkeys(shard_names("Empresas")[:-1], shard))
    with pytest.raises(ReceitaFormatError, match="differ"):
        list(dataset("companies").parse(io.BytesIO(archive)))


def test_parse_rejects_wrong_column_count(
    dataset: Dataset, make_archive: Archive, make_shard: Shard
) -> None:
    archive = archive_of(make_archive, make_shard, b'"1";"2"\n')
    with pytest.raises(ReceitaFormatError, match="2 columns, expected 7"):
        list(dataset("companies").parse(io.BytesIO(archive)))


def test_parse_rejects_shard_with_many_files(
    dataset: Dataset, make_archive: Archive, make_shard: Shard
) -> None:
    shard = make_shard(("a.csv", b""), ("b.csv", b""))
    archive = make_archive(dict.fromkeys(shard_names("Empresas"), shard))
    with pytest.raises(ReceitaFormatError, match="expected 1"):
        list(dataset("companies").parse(io.BytesIO(archive)))


def test_fetch_is_not_implemented(dataset: Dataset) -> None:
    with pytest.raises(NotImplementedError):
        dataset("companies").fetch(None, None, None)


@pytest.mark.parametrize(
    ("name", "expected"),
    [
        ("JOANA DA SILVA 12345678901", "JOANA DA SILVA"),
        ("JOANA DA SILVA 123.456.789-01 ", "JOANA DA SILVA"),
        ("12345678901", None),
        ("ACME 2000 LTDA", "ACME 2000 LTDA"),
        ("41.273.592 HELIO DE JESUS", "41.273.592 HELIO DE JESUS"),
    ],
)
def test_parse_strips_a_trailing_personal_id(
    name: str,
    expected: str | None,
    dataset: Dataset,
    make_archive: Archive,
    make_shard: Shard,
) -> None:
    row = f'"00000000";"{name}";"2135";"50";"1000,00";"01";""\n'
    archive = archive_of(make_archive, make_shard, row.encode("latin-1"))
    records = list(dataset("companies").parse(io.BytesIO(archive)))
    assert {r["razao_social"] for r in records} == {expected}
