"""Every registry key column must carry its null and uniqueness tests in dbt."""

from pathlib import Path
from typing import Any, cast

import pytest
import yaml
from foz_datasets.registry import DatasetSpec, load_registry

SCHEMA = Path(__file__).resolve().parents[1] / "transform" / "models" / "gold"
SCHEMA_FILE = SCHEMA / "schema.yml"
COMBINATION_TEST = "unique_combination"


def name_of(test: Any) -> str | None:
    if isinstance(test, str):
        return test
    if isinstance(test, dict):
        names = [str(name) for name in cast("dict[Any, Any]", test)]
        return names[0] if len(names) == 1 else None
    return None


def declared_tests(node: dict[str, Any]) -> list[Any]:
    return list(node.get("data_tests") or node.get("tests") or [])


def load_models(path: Path = SCHEMA_FILE) -> dict[str, dict[str, Any]]:
    document = yaml.safe_load(path.read_text("utf-8"))
    return {model["name"]: model for model in document["models"]}


def combination_columns(model: dict[str, Any]) -> list[tuple[str, ...]]:
    found: list[tuple[str, ...]] = []
    for test in declared_tests(model):
        if name_of(test) != COMBINATION_TEST:
            continue
        arguments = test[COMBINATION_TEST].get("arguments", test[COMBINATION_TEST])
        found.append(tuple(arguments["columns"]))
    return found


def key_problems(spec: DatasetSpec, models: dict[str, dict[str, Any]]) -> list[str]:
    model = models.get(spec.name)
    if model is None:
        return [f"dataset {spec.name}: no model in {SCHEMA_FILE.name}"]
    columns = {column["name"]: column for column in model.get("columns", [])}
    problems: list[str] = []
    for key in spec.primary_key:
        tests = [name_of(t) for t in declared_tests(columns.get(key, {}))]
        if "not_null" not in tests:
            problems.append(f"dataset {spec.name}: key column {key} lacks not_null")
    if len(spec.primary_key) == 1:
        key = spec.primary_key[0]
        tests = [name_of(t) for t in declared_tests(columns.get(key, {}))]
        if "unique" not in tests:
            problems.append(f"dataset {spec.name}: key column {key} lacks unique")
    elif set(spec.primary_key) not in [set(c) for c in combination_columns(model)]:
        problems.append(
            f"dataset {spec.name}: composite key {list(spec.primary_key)} "
            f"lacks {COMBINATION_TEST}"
        )
    return problems


@pytest.mark.parametrize("spec", list(load_registry()), ids=lambda s: s.name)
def test_every_registry_key_has_null_and_uniqueness_tests(spec: DatasetSpec) -> None:
    assert key_problems(spec, load_models()) == []


def spec_with_key(*key: str) -> DatasetSpec:
    return DatasetSpec.model_validate(
        {
            "name": "readings",
            "table": "gold.readings",
            "primary_key": list(key),
            "fields": [*key, "source_name", "source_record_id", "run_id"],
            "min_plan": "free",
            "sources": ["s"],
            "license": "l",
            "attribution": "a",
            "redistributable": False,
        }
    )


def model(columns: dict[str, list[Any]], model_tests: list[Any] | None = None) -> Any:
    entry: dict[str, Any] = {
        "name": "readings",
        "columns": [{"name": n, "data_tests": t} for n, t in columns.items()],
    }
    if model_tests is not None:
        entry["data_tests"] = model_tests
    return {"readings": entry}


def combination(*columns: str) -> dict[str, Any]:
    return {COMBINATION_TEST: {"arguments": {"columns": list(columns)}}}


def test_a_key_without_not_null_is_reported_with_dataset_and_column() -> None:
    models = model({"reading_id": ["unique"]})
    assert key_problems(spec_with_key("reading_id"), models) == [
        "dataset readings: key column reading_id lacks not_null"
    ]


def test_a_single_key_without_unique_is_reported() -> None:
    models = model({"reading_id": ["not_null"]})
    assert key_problems(spec_with_key("reading_id"), models) == [
        "dataset readings: key column reading_id lacks unique"
    ]


def test_a_single_key_with_both_tests_passes() -> None:
    models = model({"reading_id": ["unique", {"not_null": {"config": {}}}]})
    assert key_problems(spec_with_key("reading_id"), models) == []


def test_a_composite_key_needs_not_null_on_each_column_and_a_combination() -> None:
    models = model({"a": ["not_null"], "b": ["not_null"]}, [combination("a", "b")])
    assert key_problems(spec_with_key("a", "b"), models) == []


def test_a_composite_key_without_not_null_is_reported() -> None:
    models = model({"a": ["not_null"], "b": []}, [combination("b", "a")])
    assert key_problems(spec_with_key("a", "b"), models) == [
        "dataset readings: key column b lacks not_null"
    ]


def test_a_composite_key_without_the_matching_combination_is_reported() -> None:
    models = model({"a": ["not_null"], "b": ["not_null"]}, [combination("a")])
    assert key_problems(spec_with_key("a", "b"), models) == [
        "dataset readings: composite key ['a', 'b'] lacks unique_combination"
    ]


def test_a_dataset_without_a_model_is_reported() -> None:
    assert key_problems(spec_with_key("a"), {}) == [
        "dataset readings: no model in schema.yml"
    ]
