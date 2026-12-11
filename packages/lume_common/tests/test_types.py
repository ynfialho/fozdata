"""Tests for Cnpj and Partition."""

import pytest
from lume_common.types import Cnpj, Partition
from pydantic import BaseModel, ValidationError

VALID = "11222333000181"
ALNUM = "12ABC34501DE35"


class Company(BaseModel):
    cnpj: Cnpj


def test_valid_cnpj() -> None:
    assert Cnpj(VALID) == VALID


def test_masked_round_trip() -> None:
    assert Cnpj(VALID).masked == "11.222.333/0001-81"
    assert Cnpj.from_masked("11.222.333/0001-81") == Cnpj(VALID)


def test_alphanumeric_cnpj() -> None:
    assert Cnpj(ALNUM).masked == "12.ABC.345/01DE-35"
    assert Cnpj.from_masked("12.abc.345/01de-35") == Cnpj(ALNUM)


@pytest.mark.parametrize(
    "value",
    [
        "12ABC34501DE36",
        "12abc34501de35",
        "12ABC34501DEAB",
        "12ABC34501D-35",
        "ÀÁABC34501DE35",
        "AAAAAAAAAAAAAA",
        "",
        "1122233300018",
        "112223330001811",
        "11222333000182",
        "11222333000191",
        "00000000000000",
        "1122233300018a",
        "11.222.333/0001-81",
        "\u0661\u0661\u0662\u0662\u0662\u0663\u0663\u0663\u0660\u0660\u0660\u0661\u0668\u0661",
    ],
)
def test_invalid_cnpj(value: str) -> None:
    with pytest.raises(ValueError, match="CNPJ"):
        Cnpj(value)


def test_cnpj_in_pydantic_model() -> None:
    company = Company(cnpj=Cnpj(VALID))
    assert company.model_dump_json() == f'{{"cnpj":"{VALID}"}}'
    assert Company.model_validate({"cnpj": VALID}).cnpj == VALID
    with pytest.raises(ValidationError):
        Company.model_validate({"cnpj": "12345678901234"})


def test_partition_accepts_day_and_month_keys() -> None:
    assert Partition("pncp", "procurements", "2026-11-03").key == "2026-11-03"
    assert Partition("receita_cnpj", "company", "2026-11").key == "2026-11"


@pytest.mark.parametrize(
    ("source", "dataset", "key"),
    [
        ("PNCP", "procurements", "2026-11-03"),
        ("pncp", "../x", "2026-11-03"),
        ("pncp", "procurements", "2026-11-3"),
        ("pncp", "procurements", "2026/11/03"),
        ("pncp", "procurements", "2026-02-30"),
        ("pncp", "procurements", "2026-13"),
        ("pncp", "procurements", "\u0662\u0660\u0662\u0666-\u0661\u0661-\u0660\u0663"),
        ("pncp", "procurements", ""),
    ],
)
def test_partition_rejects_unsafe_values(source: str, dataset: str, key: str) -> None:
    with pytest.raises(ValueError, match="must be"):
        Partition(source, dataset, key)
