"""Pin the person-id dbt macros against transform/tests/fixtures/person_id_cases.csv.

The macros in transform/macros/parsing.sql are rendered with plain Jinja and
run on the compose Postgres. Every value in the case file is synthetic. The
file is the reference for any other engine that reimplements the macros.
"""

import csv
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import jinja2
import pytest
from fake_source.database import connect_postgres

REPO = Path(__file__).resolve().parents[1]
MACROS = REPO / "transform" / "macros" / "parsing.sql"
CASES = REPO / "transform" / "tests" / "fixtures" / "person_id_cases.csv"
NULL = "\\N"
MACRO_NAMES = (
    "has_person_id",
    "without_person_id",
    "has_valid_person_id",
    "without_valid_person_id",
)
CATEGORIES = frozenset(
    {
        "formatted",
        "bare",
        "embedded",
        "adjacent",
        "repeated",
        "invalid_check",
        "cnpj_like",
        "empty",
    }
)
BOOLEANS = {"true": True, "false": False}


def decode(value: str) -> str | None:
    return None if value == NULL else value


def load_cases() -> list[dict[str, str]]:
    with CASES.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def expected(case: Mapping[str, str]) -> tuple[Any, ...]:
    return tuple(
        BOOLEANS[case[name]] if name.startswith("has_") else decode(case[name])
        for name in MACRO_NAMES
    )


SELECT_TEMPLATE = (
    "select cases.case_id"
    "{% for name in names %}, {{ macros[name]('cases.raw_value') }} as {{ name }}"
    "{% endfor %} from person_id_cases as cases"
)


def macro_select() -> bytes:
    environment = jinja2.Environment(extensions=["jinja2.ext.do"], autoescape=True)
    module = environment.from_string(MACROS.read_text(encoding="utf-8")).module
    macros = {name: getattr(module, name) for name in MACRO_NAMES}
    query = environment.from_string(SELECT_TEMPLATE).render(
        names=MACRO_NAMES, macros=macros
    )
    return query.encode()


CASE_ROWS = load_cases()


@pytest.fixture(scope="module")
def actual() -> Iterator[dict[str, tuple[Any, ...]]]:
    connection = connect_postgres()
    with connection:
        connection.execute(
            "create temporary table person_id_cases (case_id text, raw_value text)"
        )
        with connection.cursor() as cursor:
            cursor.executemany(
                "insert into person_id_cases values (%s, %s)",
                [(case["case_id"], decode(case["raw_value"])) for case in CASE_ROWS],
            )
        rows: list[tuple[Any, ...]] = connection.execute(macro_select()).fetchall()
        yield {str(row[0]): row[1:] for row in rows}


def test_case_file_is_well_formed() -> None:
    identifiers = [case["case_id"] for case in CASE_ROWS]
    assert len(identifiers) == len(set(identifiers))
    assert {case["category"] for case in CASE_ROWS} == CATEGORIES
    for case in CASE_ROWS:
        assert case["case_id"].startswith(f"{case['category']}_")
        for name in MACRO_NAMES:
            if name.startswith("has_"):
                assert case[name] in BOOLEANS


@pytest.mark.parametrize("case", CASE_ROWS, ids=[case["case_id"] for case in CASE_ROWS])
def test_macros_match_the_case_file(
    case: dict[str, str], actual: dict[str, tuple[Any, ...]]
) -> None:
    assert actual[case["case_id"]] == expected(case)
