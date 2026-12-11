"""Validation of the gold dataset registry."""

import json
from pathlib import Path
from typing import Any

import pytest
from lume_datasets.registry import (
    CURSOR_COLUMNS,
    ORIGIN_COLUMNS,
    SYNC_COLUMNS,
    RegistryError,
    load_registry,
    parse_registry,
)

SIX_DATASETS = [
    "company",
    "procurements",
    "procurement_items",
    "awards",
    "contracts",
    "sanctions",
]


def entry(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "name": "awards",
        "table": "gold.awards",
        "primary_key": ["procurement_id", "supplier_cnpj"],
        "entity_keys": [{"type": "cnpj", "column": "supplier_cnpj"}],
        "filters": ["supplier_cnpj"],
        "fields": ["procurement_id", "supplier_cnpj", *ORIGIN_COLUMNS],
        "min_plan": "free",
        "sources": ["pncp"],
        "license": "some licence",
        "attribution": "Fonte: somewhere",
        "redistributable": True,
    }
    return {**base, **overrides}


def dump(*entries: dict[str, Any]) -> str:
    return json.dumps(list(entries))


def test_shipped_registry_lists_the_six_canonical_datasets() -> None:
    registry = load_registry()
    assert registry.names() == SIX_DATASETS
    assert len(registry) == len(SIX_DATASETS)


def test_shipped_registry_declares_licence_terms_for_every_dataset() -> None:
    for dataset in load_registry():
        assert dataset.license.strip()
        assert dataset.attribution.strip()
        assert isinstance(dataset.redistributable, bool)
        assert dataset.sources


def test_shipped_awards_entry_matches_the_plan() -> None:
    awards = load_registry().get("awards")
    assert awards.primary_key == ("procurement_id", "item_no", "supplier_cnpj")
    assert awards.schema_name == "gold"
    assert awards.table_name == "awards"
    assert {key.column for key in awards.entity_keys} == {
        "supplier_cnpj",
        "buyer_cnpj",
    }


def test_load_reads_a_given_path(tmp_path: Path) -> None:
    path = tmp_path / "registry.yaml"
    path.write_text(dump(entry()), "utf-8")
    registry = load_registry(path)
    assert registry.names() == ["awards"]
    assert [d.name for d in registry.redistributable()] == ["awards"]


def test_not_redistributable_datasets_are_left_out_of_exports() -> None:
    registry = parse_registry(dump(entry(redistributable=False)))
    assert registry.redistributable() == []


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"table": "silver.awards"}, "table must be gold.awards"),
        ({"primary_key": ["missing"]}, "primary_key names columns"),
        ({"filters": ["missing"]}, "filters names columns"),
        (
            {"entity_keys": [{"type": "cnpj", "column": "missing"}]},
            "entity_keys names columns",
        ),
        ({"fields": ["procurement_id", "supplier_cnpj"]}, "origin columns"),
        (
            {"fields": ["procurement_id", "supplier_cnpj", "row_id", *ORIGIN_COLUMNS]},
            "sync columns",
        ),
        (
            {"fields": ["procurement_id", "supplier_cnpj", "Bad", *ORIGIN_COLUMNS]},
            "not snake_case",
        ),
        (
            {"fields": ["procurement_id", "procurement_id", *ORIGIN_COLUMNS]},
            "fields repeats",
        ),
        ({"sources": ["pncp", "pncp"]}, "sources repeats"),
        ({"license": ""}, "license"),
        ({"attribution": ""}, "attribution"),
        ({"min_plan": "gold"}, "min_plan"),
        ({"entity_keys": [{"type": "cep", "column": "supplier_cnpj"}]}, "type"),
        ({"extra": 1}, "extra"),
    ],
)
def test_invalid_entries_are_rejected(overrides: dict[str, Any], message: str) -> None:
    with pytest.raises(RegistryError, match=message):
        parse_registry(dump(entry(**overrides)))


def test_missing_licence_fields_are_rejected() -> None:
    for field in ("license", "attribution", "redistributable"):
        broken = entry()
        del broken[field]
        with pytest.raises(RegistryError, match=field):
            parse_registry(dump(broken))


def test_repeated_dataset_names_are_rejected() -> None:
    with pytest.raises(RegistryError, match="dataset names repeats"):
        parse_registry(dump(entry(), entry()))


@pytest.mark.parametrize("text", ["", "{}", "- [unclosed", "name: awards"])
def test_malformed_documents_are_rejected(text: str) -> None:
    with pytest.raises(RegistryError):
        parse_registry(text)


def test_cursor_columns_are_the_api_cursor() -> None:
    assert CURSOR_COLUMNS == ("updated_at", "row_id")
    assert SYNC_COLUMNS == ("updated_at", "row_id", "deleted_at")


def test_fields_must_not_list_the_tombstone() -> None:
    fields = ["procurement_id", "supplier_cnpj", "deleted_at", *ORIGIN_COLUMNS]
    with pytest.raises(RegistryError, match="sync columns"):
        parse_registry(dump(entry(fields=fields)))
