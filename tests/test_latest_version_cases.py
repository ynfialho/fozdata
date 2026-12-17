"""Pin the latest_version dbt macro on Postgres and DuckDB with one case file.

The macro in transform/macros/latest_version.sql is rendered with plain Jinja
and a stub of ``adapter.dispatch``, then run on the compose Postgres and on an
in-memory DuckDB over the same rows in
transform/tests/fixtures/latest_version_cases.csv. Every value is synthetic.
"""

import csv
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import jinja2
import pytest
from fake_source.database import connect_postgres

REPO = Path(__file__).resolve().parents[1]
MACROS = REPO / "transform" / "macros" / "latest_version.sql"
CASES = REPO / "transform" / "tests" / "fixtures" / "latest_version_cases.csv"
NULL = "\\N"
KEY = "bronze.payload ->> 'key'"
RECENCY = "(bronze.payload ->> 'updated')::timestamp"
COLUMNS = (
    "row_id",
    "key",
    "partition_key",
    "run_id",
    "loaded_at",
    "record_no",
    "updated",
)
STRATEGIES = {"plain": None, "recency": RECENCY}
ENGINES = ("postgres", "duckdb")
SCENARIOS = frozenset(
    {
        "single",
        "newer_update_old_partition",
        "partition_decides_tie",
        "null_recency_loses",
        "all_null_recency",
        "loaded_at_decides",
        "partition_beats_loaded_at",
        "record_no_breaks_tie",
        "run_id_breaks_tie",
        "independent_a",
        "independent_b",
    }
)
BOOLEANS = {"true": True, "false": False}
SELECT_TEMPLATE = (
    "select latest.payload ->> 'row_id' from"
    " ({{ latest_version('bronze_table', key | safe,"
    " (recency | safe) if recency is not none else none) }}) as latest"
)


def decode(value: str) -> str | None:
    return None if value == NULL else value


def load_cases() -> list[dict[str, str]]:
    with CASES.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


CASE_ROWS = load_cases()


def expected(strategy: str) -> set[str]:
    column = f"wins_{strategy}"
    return {case["row_id"] for case in CASE_ROWS if BOOLEANS[case[column]]}


class Adapter:
    def __init__(self, engine: str, module: Any) -> None:
        self.engine = engine
        self.module = module

    def dispatch(self, name: str) -> Callable[..., Any]:
        return getattr(self.module, f"{self.engine}__{name}")


def stub_source(schema: str, table: str) -> str:
    return "latest_version_cases"


def stub_return(value: Any) -> Any:
    return value


def render(engine: str, recency: str | None) -> bytes:
    environment = jinja2.Environment(extensions=["jinja2.ext.do"], autoescape=True)
    macros = MACROS.read_text(encoding="utf-8")
    stubs: dict[str, Any] = {"source": stub_source, "return": stub_return}
    environment.globals.update(stubs)
    dispatching: dict[str, Any] = {
        "adapter": Adapter(engine, environment.from_string(macros).module)
    }
    environment.globals.update(dispatching)
    template = environment.from_string(macros + SELECT_TEMPLATE)
    return template.render(
        key=KEY,
        recency=recency,
    ).encode()


def payload(case: dict[str, str]) -> str:
    fields = {name: decode(case[name]) for name in ("row_id", "key", "updated")}
    return json.dumps(fields)


def insert_rows() -> list[tuple[Any, ...]]:
    return [
        (
            case["partition_key"],
            case["run_id"],
            case["loaded_at"],
            int(case["record_no"]),
            payload(case),
        )
        for case in CASE_ROWS
    ]


def postgres_rows(recency: str | None) -> set[str]:
    connection = connect_postgres()
    with connection:
        connection.execute(
            "create temporary table latest_version_cases ("
            "partition_key text not null, run_id text not null, "
            "loaded_at timestamptz not null, "
            "record_no integer not null, payload jsonb not null)"
        )
        with connection.cursor() as cursor:
            cursor.executemany(
                "insert into latest_version_cases values (%s, %s, %s, %s, %s)",
                insert_rows(),
            )
        result = connection.execute(render("postgres", recency)).fetchall()
    return {row[0] for row in result}


def duckdb_rows(recency: str | None) -> set[str]:
    connection = duckdb.connect()
    try:
        connection.execute(
            "create table latest_version_cases ("
            "partition_key varchar not null, run_id varchar not null, "
            "loaded_at timestamptz not null, "
            "record_no integer not null, payload varchar not null)"
        )
        connection.executemany(
            "insert into latest_version_cases values (?, ?, ?, ?, ?)", insert_rows()
        )
        result = connection.execute(render("duckdb", recency).decode()).fetchall()
    finally:
        connection.close()
    return {row[0] for row in result}


def test_case_file_is_well_formed() -> None:
    identifiers = [case["row_id"] for case in CASE_ROWS]
    assert len(identifiers) == len(set(identifiers))
    assert {case["key"] for case in CASE_ROWS} == SCENARIOS
    for case in CASE_ROWS:
        assert tuple(case)[: len(COLUMNS)] == COLUMNS
        assert case["row_id"].startswith(f"{case['key']}_")
    for strategy in STRATEGIES:
        winners = [
            case["key"] for case in CASE_ROWS if BOOLEANS[case[f"wins_{strategy}"]]
        ]
        assert sorted(winners) == sorted(SCENARIOS)


RUNNERS = {"postgres": postgres_rows, "duckdb": duckdb_rows}


@pytest.mark.parametrize("engine", ENGINES)
@pytest.mark.parametrize("strategy", STRATEGIES)
def test_macro_picks_the_expected_rows(engine: str, strategy: str) -> None:
    assert RUNNERS[engine](STRATEGIES[strategy]) == expected(strategy)
