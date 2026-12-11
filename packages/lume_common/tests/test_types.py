"""Tests for Cnpj and Partition."""

import pytest
from lume_common.types import Cnpj, Partition
from pydantic import BaseModel, ValidationError

VALID = "11222333000181"


class Company(BaseModel):
    cnpj: Cnpj


def test_valid_cnpj() -> None:
    assert Cnpj(VALID) == VALID


def test_masked_round_trip() -> None:
    assert Cnpj(VALID).masked == "11.222.333/0001-81"
    assert Cnpj.from_masked("11.222.333/0001-81") == Cnpj(VALID)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "1122233300018",
        "112223330001811",
        "11222333000182",
        "11222333000191",
        "00000000000000",
        "1122233300018a",
        "11.222.333/0001-81",
        "١١٢٢٢٣٣٣٠٠٠١٨١",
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
        ("pncp", "procurements", ""),
    ],
)
def test_partition_rejects_unsafe_values(source: str, dataset: str, key: str) -> None:
    with pytest.raises(ValueError, match="must be"):
        Partition(source, dataset, key)
