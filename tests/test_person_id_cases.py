"""Pin the person-id dbt macros against transform/tests/fixtures/person_id_cases.csv.

dbt compiles one query through the real macros for each target of
transform/profiles.yml: ``default`` runs on the compose Postgres and ``lake``
on an in-memory DuckDB. The query also runs the no_person_id generic test, with
and without the checksum, so the column tests are proven on both engines.
Every value in the case file is synthetic.
"""

import csv
import json
import subprocess
from collections.abc import Callable, Iterator, Mapping
from pathlib import Path
from typing import Any

import duckdb
import pytest
from fake_source.database import connect_postgres
from foz_cli.transform import dbt_executable

REPO = Path(__file__).resolve().parents[1]
PROJECT = REPO / "transform"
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
TARGETS = ("default", "lake")
CASES_DDL = "create temporary table person_id_cases (case_id text, raw_value text)"
INLINE_QUERY = """
with
flagged as ({{ test_no_person_id('person_id_cases', 'raw_value') }}),
checked as (
    {{ test_no_person_id('person_id_cases', 'raw_value', checksum=true) }}
)
select
    cases.case_id,
    {{ has_person_id('cases.raw_value') }} as has_person_id,
    {{ without_person_id('cases.raw_value') }} as without_person_id,
    {{ has_valid_person_id('cases.raw_value') }} as has_valid_person_id,
    {{ without_valid_person_id('cases.raw_value') }} as without_valid_person_id,
    coalesce(cases.raw_value in (select raw_value from flagged), false),
    coalesce(cases.raw_value in (select raw_value from checked), false)
from person_id_cases as cases
"""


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


CASE_ROWS = load_cases()
CASE_VALUES = [(case["case_id"], decode(case["raw_value"])) for case in CASE_ROWS]


def compile_query(target: str, scratch: Path) -> str:
    completed = subprocess.run(
        [
            dbt_executable(),
            "compile",
            "--inline",
            INLINE_QUERY,
            "--project-dir",
            str(PROJECT),
            "--profiles-dir",
            str(PROJECT),
            "--target",
            target,
            "--target-path",
            str(scratch / "target"),
            "--log-path",
            str(scratch / "logs"),
            "--quiet",
            "--no-populate-cache",
            "--no-introspect",
            "--output",
            "json",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    code = json.loads(completed.stdout)["compiled"]
    assert isinstance(code, str)
    return code


def run_on_postgres(query: str) -> list[tuple[Any, ...]]:
    connection = connect_postgres()
    with connection:
        connection.execute(CASES_DDL)
        with connection.cursor() as cursor:
            cursor.executemany(
                "insert into person_id_cases values (%s, %s)",
                CASE_VALUES,
            )
        return connection.execute(query.encode()).fetchall()


def run_on_duckdb(query: str) -> list[tuple[Any, ...]]:
    with duckdb.connect() as connection:
        connection.execute(CASES_DDL)
        connection.executemany(
            "insert into person_id_cases values (?, ?)",
            CASE_VALUES,
        )
        return connection.execute(query).fetchall()


ENGINES: dict[str, Callable[[str], list[tuple[Any, ...]]]] = {
    "default": run_on_postgres,
    "lake": run_on_duckdb,
}


@pytest.fixture(scope="module", params=TARGETS)
def actual(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Iterator[dict[str, tuple[Any, ...]]]:
    target: str = request.param
    query = compile_query(target, tmp_path_factory.mktemp(f"dbt_{target}"))
    rows = ENGINES[target](query)
    assert len(rows) == len(CASE_ROWS)
    yield {str(row[0]): tuple(row[1:]) for row in rows}


def test_case_file_is_well_formed() -> None:
    identifiers = [case["case_id"] for case in CASE_ROWS]
    assert len(identifiers) == len(set(identifiers))
    assert {case["category"] for case in CASE_ROWS} == CATEGORIES
    for case in CASE_ROWS:
        assert case["case_id"].startswith(f"{case['category']}_")
        for name in MACRO_NAMES:
            if name.startswith("has_"):
                assert case[name] in BOOLEANS


def test_each_target_compiles_its_own_dialect(tmp_path: Path) -> None:
    postgres = compile_query("default", tmp_path / "default")
    lake = compile_query("lake", tmp_path / "lake")
    assert "(?<![0-9])" in postgres
    assert "\\x{E000}" not in postgres
    assert "\\x{E000}" in lake
    assert "(?<!" not in lake
    assert "generate_series" not in lake


@pytest.mark.parametrize("case", CASE_ROWS, ids=[case["case_id"] for case in CASE_ROWS])
def test_macros_match_the_case_file(
    case: dict[str, str], actual: dict[str, tuple[Any, ...]]
) -> None:
    assert actual[case["case_id"]][: len(MACRO_NAMES)] == expected(case)


@pytest.mark.parametrize("case", CASE_ROWS, ids=[case["case_id"] for case in CASE_ROWS])
def test_no_person_id_test_flags_the_case(
    case: dict[str, str], actual: dict[str, tuple[Any, ...]]
) -> None:
    flagged, checked = actual[case["case_id"]][len(MACRO_NAMES) :]
    assert flagged == BOOLEANS[case["has_person_id"]]
    assert checked == BOOLEANS[case["has_valid_person_id"]]
