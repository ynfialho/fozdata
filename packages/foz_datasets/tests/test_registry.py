"""Validation of the gold dataset registry."""

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
from foz_common.clock import zone_of
from foz_datasets.registry import (
    CURSOR_COLUMNS,
    DEFAULT_HOT_WINDOW_MONTHS,
    ORIGIN_COLUMNS,
    SYNC_COLUMNS,
    HotWindow,
    PrunedWith,
    RegistryError,
    load_registry,
    parse_registry,
)
from pydantic import ValidationError

SAO_PAULO = zone_of("America/Sao_Paulo")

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


def windowed(**window: Any) -> dict[str, Any]:
    return entry(
        fields=["procurement_id", "supplier_cnpj", "awarded_at", *ORIGIN_COLUMNS],
        hot_window={"column": "awarded_at", "null_is_hot": False, **window},
    )


def test_hot_window_is_parsed() -> None:
    spec = parse_registry(dump(windowed(months=6))).get("awards")
    assert spec.hot_window == HotWindow(
        column="awarded_at", months=6, null_is_hot=False
    )


def test_hot_window_months_default_to_twelve() -> None:
    spec = parse_registry(dump(windowed())).get("awards")
    assert spec.hot_window is not None
    assert spec.hot_window.months == DEFAULT_HOT_WINDOW_MONTHS
    assert HotWindow(column="awarded_at", null_is_hot=False).months == (
        DEFAULT_HOT_WINDOW_MONTHS
    )


def test_hot_window_is_optional() -> None:
    assert parse_registry(dump(entry())).get("awards").hot_window is None


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        (
            {"hot_window": {"column": "published_at", "null_is_hot": False}},
            "hot_window column 'published_at' is not a field",
        ),
        (
            {"hot_window": {"column": "supplier_cnpj", "null_is_hot": False}},
            "hot_window column 'supplier_cnpj' is not a date or timestamp",
        ),
        ({"hot_window": {"column": "supplier_cnpj", "months": 0}}, "months"),
        ({"hot_window": {"months": 12}}, "column"),
        ({"hot_window": {"column": "supplier_cnpj", "extra": 1}}, "extra"),
    ],
)
def test_invalid_hot_windows_are_rejected(
    overrides: dict[str, Any], message: str
) -> None:
    with pytest.raises(RegistryError, match=message):
        parse_registry(dump(entry(**overrides)))


@pytest.mark.parametrize("months", [0, -1, -12])
def test_hot_window_months_must_be_positive(months: int) -> None:
    with pytest.raises(RegistryError, match="months"):
        parse_registry(dump(windowed(months=months)))


def test_hot_window_column_may_be_a_date_column() -> None:
    document = entry(
        fields=["procurement_id", "supplier_cnpj", "signed_date", *ORIGIN_COLUMNS],
        hot_window={"column": "signed_date", "null_is_hot": False},
    )
    assert parse_registry(dump(document)).get("awards").hot_window is not None


def test_shipped_time_based_datasets_declare_a_window() -> None:
    registry = load_registry()
    windows = {
        spec.name: (
            spec.hot_window.column,
            spec.hot_window.months,
            spec.hot_window.null_is_hot,
        )
        for spec in registry
        if spec.hot_window is not None
    }
    assert windows == {
        "procurements": ("published_at", 12, False),
        "awards": ("awarded_at", 12, False),
        "contracts": ("ends_at", 12, True),
        "sanctions": ("ends_at", 12, True),
    }
    assert registry.get("company").hot_window is None
    assert registry.get("procurement_items").hot_window is None


@pytest.mark.parametrize("name", ["contracts", "sanctions"])
def test_shipped_open_ended_datasets_filter_on_their_window_column(name: str) -> None:
    assert "ends_at" in load_registry().get(name).filters


@pytest.mark.parametrize(
    ("months", "today", "expected"),
    [
        (12, date(2026, 12, 17), date(2025, 12, 1)),
        (12, date(2026, 1, 1), date(2025, 1, 1)),
        (12, date(2026, 12, 31), date(2025, 12, 1)),
        (1, date(2026, 1, 15), date(2025, 12, 1)),
        (1, date(2026, 3, 31), date(2026, 2, 1)),
        (3, date(2026, 2, 28), date(2025, 11, 1)),
        (6, date(2024, 2, 29), date(2023, 8, 1)),
        (24, date(2026, 6, 30), date(2024, 6, 1)),
        (13, date(2026, 1, 31), date(2024, 12, 1)),
    ],
)
def test_window_start_is_day_one_of_the_month_n_months_back(
    months: int, today: date, expected: date
) -> None:
    window = HotWindow(column="awarded_at", months=months, null_is_hot=False)
    noon = datetime(today.year, today.month, today.day, 15, tzinfo=UTC)
    assert window.window_start(noon, SAO_PAULO) == expected


def test_null_is_hot_is_required_and_names_the_dataset_and_column() -> None:
    document = entry(
        fields=["procurement_id", "supplier_cnpj", "awarded_at", *ORIGIN_COLUMNS],
        hot_window={"column": "awarded_at", "months": 6},
    )
    with pytest.raises(RegistryError) as raised:
        parse_registry(dump(document))
    message = str(raised.value)
    assert "hot_window.null_is_hot is required" in message
    assert "say whether rows with NULL awarded_at stay hot" in message
    assert "'awards'" in message


def test_null_is_hot_has_no_default_on_the_model() -> None:
    with pytest.raises(ValidationError, match="null_is_hot"):
        HotWindow.model_validate({"column": "awarded_at"})


def test_null_is_hot_false_is_parsed() -> None:
    spec = parse_registry(dump(windowed(null_is_hot=False))).get("awards")
    assert spec.hot_window is not None
    assert spec.hot_window.null_is_hot is False


def test_null_is_hot_is_parsed() -> None:
    spec = parse_registry(dump(windowed(null_is_hot=True))).get("awards")
    assert spec.hot_window == HotWindow(
        column="awarded_at", months=DEFAULT_HOT_WINDOW_MONTHS, null_is_hot=True
    )


def test_null_is_hot_must_be_a_boolean() -> None:
    with pytest.raises(RegistryError, match="null_is_hot"):
        parse_registry(dump(windowed(null_is_hot="maybe")))


def test_window_start_depends_only_on_the_month_of_the_date() -> None:
    window = HotWindow(column="awarded_at", months=1, null_is_hot=False)
    first = datetime(2026, 1, 1, 15, tzinfo=UTC)
    last = datetime(2026, 1, 31, 15, tzinfo=UTC)
    assert window.window_start(first, SAO_PAULO) == date(2025, 12, 1)
    assert window.window_start(last, SAO_PAULO) == date(2025, 12, 1)


def test_window_start_uses_the_local_date_not_the_utc_date() -> None:
    window = HotWindow(column="awarded_at", months=1, null_is_hot=False)
    instant = datetime(2026, 1, 1, 1, 30, tzinfo=UTC)
    assert window.window_start(instant, UTC) == date(2025, 12, 1)
    assert window.window_start(instant, SAO_PAULO) == date(2025, 11, 1)


def test_window_start_rejects_a_naive_datetime() -> None:
    window = HotWindow(column="awarded_at", months=1, null_is_hot=False)
    with pytest.raises(ValueError, match="naive"):
        window.window_start(datetime(2026, 1, 1), SAO_PAULO)


def internal_entry(**overrides: Any) -> dict[str, Any]:
    defaults = {
        "name": "totals",
        "table": "gold.totals",
        "redistributable": False,
        "internal": True,
    }
    return entry(**{**defaults, **overrides})


def test_the_default_listing_hides_internal_datasets() -> None:
    registry = parse_registry(dump(entry(), internal_entry()))
    assert registry.names() == ["awards"]
    assert [spec.name for spec in registry] == ["awards"]
    assert len(registry) == 1
    assert registry.redistributable() == [registry.get("awards")]
    with pytest.raises(KeyError, match="totals"):
        registry.get("totals")


def test_with_internal_lists_every_dataset_in_file_order() -> None:
    registry = parse_registry(dump(internal_entry(), entry())).with_internal()
    assert registry.names() == ["totals", "awards"]
    assert registry.get("totals").internal
    assert not registry.get("awards").internal
    assert registry.with_internal().names() == ["totals", "awards"]


def test_datasets_are_public_unless_marked_internal() -> None:
    assert not parse_registry(dump(entry())).get("awards").internal


def test_a_repeated_name_across_public_and_internal_is_rejected() -> None:
    with pytest.raises(RegistryError, match="dataset names repeats"):
        parse_registry(
            dump(entry(), internal_entry(name="awards", table="gold.awards"))
        )


@pytest.mark.parametrize(
    "overrides",
    [
        {"redistributable": True},
        {"hot_window": {"column": "updated_date", "null_is_hot": True}},
    ],
)
def test_an_internal_dataset_is_whole_and_never_leaves_as_files(
    overrides: dict[str, Any],
) -> None:
    fields = ["procurement_id", "supplier_cnpj", "updated_date", *ORIGIN_COLUMNS]
    with pytest.raises(RegistryError, match="an internal dataset is published whole"):
        parse_registry(dump(internal_entry(fields=fields, **overrides)))


def test_shipped_registry_holds_the_internal_totals_tables() -> None:
    shipped = load_registry()
    every = shipped.with_internal()
    internal = [spec.name for spec in every if spec.internal]
    assert internal == ["supplier_totals", "agency_totals"]
    assert not set(internal) & set(shipped.names())
    assert every.get("supplier_totals").primary_key == ("supplier_cnpj",)
    assert every.get("agency_totals").primary_key == ("buyer_cnpj",)


def parent_entry(**overrides: Any) -> dict[str, Any]:
    base = {
        "name": "procurements",
        "table": "gold.procurements",
        "primary_key": ["procurement_id"],
        "entity_keys": [],
        "filters": [],
        "fields": ["procurement_id", "published_at", *ORIGIN_COLUMNS],
        "hot_window": {"column": "published_at", "null_is_hot": False},
    }
    return entry(**{**base, **overrides})


def child_entry(**overrides: Any) -> dict[str, Any]:
    base = {
        "name": "procurement_items",
        "table": "gold.procurement_items",
        "primary_key": ["procurement_id", "item_no"],
        "entity_keys": [],
        "filters": [],
        "fields": ["procurement_id", "item_no", *ORIGIN_COLUMNS],
        "pruned_with": {"dataset": "procurements", "columns": ["procurement_id"]},
    }
    return entry(**{**base, **overrides})


def test_pruned_with_is_parsed_and_listed_as_a_child() -> None:
    registry = parse_registry(dump(parent_entry(), child_entry()))
    child = registry.get("procurement_items")
    assert child.pruned_with == PrunedWith(
        dataset="procurements", columns=("procurement_id",)
    )
    assert registry.children_of("procurements") == [child]
    assert registry.children_of("procurement_items") == []
    assert registry.get("procurements").pruned_with is None


def test_pruned_with_is_optional() -> None:
    assert parse_registry(dump(entry())).get("awards").pruned_with is None


@pytest.mark.parametrize(
    ("parent", "child", "message"),
    [
        (
            {},
            {"pruned_with": {"dataset": "missing", "columns": ["procurement_id"]}},
            "pruned with 'missing', which does not exist",
        ),
        (
            {"hot_window": None},
            {},
            "which has no hot_window to prune by",
        ),
        (
            {},
            {"pruned_with": {"dataset": "procurements", "columns": ["item_no"]}},
            "which must be the primary key",
        ),
        (
            {},
            {
                "pruned_with": {
                    "dataset": "procurements",
                    "columns": ["procurement_id", "item_no"],
                }
            },
            "which must be the primary key",
        ),
        (
            {},
            {"pruned_with": {"dataset": "procurements", "columns": ["missing"]}},
            "pruned_with.columns names columns that are not fields",
        ),
        (
            {},
            {"pruned_with": {"dataset": "procurements", "columns": []}},
            "columns",
        ),
        (
            {},
            {
                "pruned_with": {
                    "dataset": "procurements",
                    "columns": ["procurement_id", "procurement_id"],
                }
            },
            "pruned_with.columns repeats",
        ),
        (
            {},
            {"pruned_with": {"dataset": "procurements", "columns": ["a"], "extra": 1}},
            "extra",
        ),
        (
            {},
            {"pruned_with": {"dataset": "procurement_items", "columns": ["item_no"]}},
            "pruned_with must name another dataset",
        ),
    ],
)
def test_invalid_pruned_with_is_rejected(
    parent: dict[str, Any], child: dict[str, Any], message: str
) -> None:
    with pytest.raises(RegistryError, match=message):
        parse_registry(dump({**parent_entry(), **parent}, child_entry(**child)))


def test_a_child_cannot_have_a_hot_window_of_its_own() -> None:
    child = child_entry(
        fields=["procurement_id", "item_no", "awarded_at", *ORIGIN_COLUMNS],
        hot_window={"column": "awarded_at", "null_is_hot": False},
    )
    with pytest.raises(RegistryError, match="pruned_with and hot_window are exclusive"):
        parse_registry(dump(parent_entry(), child))


def test_a_child_of_a_child_is_rejected() -> None:
    grandchild = entry(
        name="grandchildren",
        table="gold.grandchildren",
        primary_key=["procurement_id", "item_no"],
        entity_keys=[],
        filters=[],
        fields=["procurement_id", "item_no", *ORIGIN_COLUMNS],
        pruned_with={"dataset": "procurement_items", "columns": ["procurement_id"]},
    )
    with pytest.raises(RegistryError, match="which has no hot_window to prune by"):
        parse_registry(dump(parent_entry(), child_entry(), grandchild))


def test_shipped_procurement_items_are_pruned_with_procurements() -> None:
    registry = load_registry()
    assert registry.get("procurement_items").pruned_with == PrunedWith(
        dataset="procurements", columns=("procurement_id",)
    )
    assert [spec.name for spec in registry.children_of("procurements")] == [
        "procurement_items"
    ]
    assert [spec.name for spec in registry if spec.pruned_with is not None] == [
        "procurement_items"
    ]
