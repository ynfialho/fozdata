"""Pin the canonical text row_hash gives each column kind on Postgres and DuckDB.

``gold_text`` from ``transform/macros/gold_candidates.sql`` is rendered with
plain Jinja and run on the compose Postgres and an in-memory DuckDB over one
typed value per case. Both engines must print the same text, so a gold row
keeps its hash whichever target built it. Every value is synthetic.
"""

from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import duckdb
import jinja2
import pytest
from fake_source.database import connect_postgres
from fake_source.gold_macros import CompilerError, gold_kind, gold_text
from psycopg import Connection


@dataclass(frozen=True)
class TextCase:
    case_id: str
    postgres_type: str
    duckdb_type: str
    literal: str
    expected: str


CASES = [
    TextCase("numeric_scale", "numeric", "decimal(38,10)", "1.50", "1.5"),
    TextCase("numeric_whole", "numeric", "decimal(38,10)", "100.000", "100"),
    TextCase("numeric_zero", "numeric", "decimal(38,10)", "0.000", "0"),
    TextCase("numeric_negative", "numeric", "decimal(38,10)", "-0.50", "-0.5"),
    TextCase(
        "numeric_wide",
        "numeric",
        "decimal(38,10)",
        "1234567890123456789012345678.1234567891",
        "1234567890123456789012345678.1234567891",
    ),
    TextCase("integer", "integer", "integer", "300", "300"),
    TextCase("bigint", "bigint", "bigint", "-9000000000", "-9000000000"),
    TextCase(
        "double_tenth", "double precision", "double", "0.1", "1.0000000000000001e-01"
    ),
    TextCase(
        "double_whole", "double precision", "double", "3", "3.0000000000000000e+00"
    ),
    TextCase(
        "double_big", "double precision", "double", "1e15", "1.0000000000000000e+15"
    ),
    TextCase(
        "double_zero", "double precision", "double", "0", "0.0000000000000000e+00"
    ),
    TextCase("double_nan", "double precision", "double", "NaN", "NaN"),
    TextCase("double_inf", "double precision", "double", "Infinity", "Infinity"),
    TextCase("double_ninf", "double precision", "double", "-Infinity", "-Infinity"),
    TextCase("real_tenth", "real", "float", "0.1", "1.00000001e-01"),
    TextCase("real_big", "real", "float", "123456789.125", "1.23456792e+08"),
    TextCase("text", "text", "varchar", 'a "b" \\c', 'a "b" \\c'),
    TextCase(
        "uuid",
        "uuid",
        "uuid",
        "0E1B2C3D-0000-4000-8000-00000000000A",
        "0e1b2c3d-0000-4000-8000-00000000000a",
    ),
    TextCase("boolean_true", "boolean", "boolean", "true", "true"),
    TextCase("boolean_false", "boolean", "boolean", "false", "false"),
    TextCase("date", "date", "date", "2024-01-02", "2024-01-02"),
    TextCase(
        "instant",
        "timestamp with time zone",
        "timestamp with time zone",
        "2024-01-02 03:04:05.12-03",
        "2024-01-02T06:04:05.120000Z",
    ),
    TextCase(
        "timestamp",
        "timestamp",
        "timestamp",
        "2024-01-02 03:04:05",
        "2024-01-02T03:04:05.000000",
    ),
]


QUERY = jinja2.Environment(autoescape=True).from_string(
    "select {{ expression | safe }} from "
    "(select cast('{{ literal | replace(\"'\", \"''\") | safe }}' "
    "as {{ sql_type | safe }}) as value) as cases"
)


def query(target: str, sql_type: str, literal: str, kind: str) -> str:
    expression = gold_text(target, "cases.value", kind)
    return QUERY.render(expression=expression, literal=literal, sql_type=sql_type)


@pytest.fixture(scope="module")
def postgres() -> Iterator[Connection[Any]]:
    connection = connect_postgres()
    with connection:
        connection.execute("set time zone 'America/Sao_Paulo'")
        yield connection


@pytest.fixture(scope="module")
def lake() -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect() as connection:
        connection.execute("set TimeZone = 'America/Sao_Paulo'")
        yield connection


def on_postgres(connection: Connection[Any], case: TextCase) -> Any:
    kind = gold_kind(case.postgres_type)
    sql = query("postgres", case.postgres_type, case.literal, kind)
    row = connection.execute(sql.encode()).fetchone()
    assert row is not None
    return row[0]


def on_duckdb(connection: duckdb.DuckDBPyConnection, case: TextCase) -> Any:
    kind = gold_kind(case.duckdb_type)
    row = connection.execute(
        query("duckdb", case.duckdb_type, case.literal, kind)
    ).fetchone()
    assert row is not None
    return row[0]


@pytest.mark.parametrize("case", CASES, ids=[case.case_id for case in CASES])
def test_both_targets_print_the_same_canonical_text(
    case: TextCase,
    postgres: Connection[Any],
    lake: duckdb.DuckDBPyConnection,
) -> None:
    assert gold_kind(case.postgres_type) == gold_kind(case.duckdb_type)
    assert on_postgres(postgres, case) == case.expected
    assert on_duckdb(lake, case) == case.expected


def test_postgres_keeps_digits_past_the_tenth_decimal(
    postgres: Connection[Any],
) -> None:
    texts = [
        on_postgres(postgres, TextCase("x", "numeric", "", literal, ""))
        for literal in ("1.00000000001", "1.00000000002")
    ]
    assert texts == ["1.00000000001", "1.00000000002"]
    hashes = [postgres.execute("select md5(%s)", (text,)).fetchone() for text in texts]
    assert hashes[0] != hashes[1]


def test_postgres_blank_padded_text_drops_trailing_blanks(
    postgres: Connection[Any],
) -> None:
    case = TextCase("bpchar", "character(4)", "", "ab", "ab")
    assert gold_kind("character") == "text"
    assert on_postgres(postgres, case) == "ab"


def test_json_is_normalized_per_target(
    postgres: Connection[Any], lake: duckdb.DuckDBPyConnection
) -> None:
    literal = '{"b": 1,  "a": [1, 2]}'
    assert on_postgres(postgres, TextCase("j", "jsonb", "", literal, "")) == (
        '{"a": [1, 2], "b": 1}'
    )
    assert on_postgres(postgres, TextCase("j", "json", "", literal, "")) == (
        '{"a": [1, 2], "b": 1}'
    )
    assert on_duckdb(lake, TextCase("j", "", "json", literal, "")) == (
        '{"b":1,"a":[1,2]}'
    )


@pytest.mark.parametrize(
    "type_name",
    [
        "text[]",
        "varchar[]",
        "integer[]",
        "interval",
        "bytea",
        "blob",
        "struct(a integer)",
    ],
)
def test_types_without_a_canonical_text_fail_the_build(type_name: str) -> None:
    with pytest.raises(CompilerError, match="no canonical text"):
        gold_kind(type_name)
