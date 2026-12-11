"""Table naming rules of the bronze loader (no database needed)."""

import pytest
from lume_bronze.ddl import MAX_TABLE_LENGTH, table_identifier, table_name


def test_table_name_joins_source_and_dataset() -> None:
    assert table_name("pncp", "procurements") == "pncp__procurements"


@pytest.mark.parametrize(
    ("source", "dataset"),
    [
        ("Pncp", "items"),
        ("pncp", "bad-name"),
        ("pncp", 'items"; DROP TABLE x; --'),
        ("1pncp", "items"),
        ("pncp", ""),
    ],
)
def test_rejects_names_that_are_not_snake_case(source: str, dataset: str) -> None:
    with pytest.raises(ValueError, match="snake_case"):
        table_name(source, dataset)


def test_rejects_names_too_long_for_postgres() -> None:
    with pytest.raises(ValueError, match="longer than"):
        table_name("a" * MAX_TABLE_LENGTH, "b")


def test_identifier_is_schema_qualified() -> None:
    assert table_identifier("pncp", "items").as_string() == '"bronze"."pncp__items"'
