"""Pin the parsing, payload and silver type dbt macros on Postgres and DuckDB.

``transform/macros/parsing.sql``, ``payload.sql`` and ``lake_silver.sql`` are rendered
with plain Jinja and an ``adapter.dispatch`` stand-in that picks the
``<target>__<name>`` variant, then run on the compose Postgres and on an
in-memory DuckDB. Both engines must return what
``transform/tests/fixtures/parsing_cases.csv`` lists. Every value is synthetic.
"""

import csv
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import jinja2
import psycopg
import pytest
import yaml
from fake_source.database import connect_postgres

REPO = Path(__file__).resolve().parents[1]
TRANSFORM = REPO / "transform"
SQL_STRING_FILE = TRANSFORM / "macros" / "sql_string.sql"
MACRO_FILES = (
    SQL_STRING_FILE,
    TRANSFORM / "macros" / "parsing.sql",
    TRANSFORM / "macros" / "payload.sql",
    TRANSFORM / "macros" / "lake_silver.sql",
)
CASES = TRANSFORM / "tests" / "fixtures" / "parsing_cases.csv"
NULL = "\\N"
TARGETS = ("postgres", "duckdb")
VALUE_MACROS = (
    "cnpj",
    "local_timestamp",
    "brazilian_number",
    "compact_date",
    "day_month_year",
)
PAYLOAD_MACRO = "payload_text"
MACRO_NAMES = frozenset({*VALUE_MACROS, PAYLOAD_MACRO})
PARSERS: dict[str, Callable[[str], Any]] = {
    "cnpj": str,
    "local_timestamp": datetime.fromisoformat,
    "brazilian_number": Decimal,
    "compact_date": date.fromisoformat,
    "day_month_year": date.fromisoformat,
    PAYLOAD_MACRO: str,
}
VARIABLES: dict[str, str] = yaml.safe_load(
    (TRANSFORM / "dbt_project.yml").read_text(encoding="utf-8")
)["vars"]


@dataclass(frozen=True)
class Case:
    case_id: str
    macro: str
    raw_value: str | None
    argument: str
    expected: Any


def decode(value: str) -> str | None:
    return None if value == NULL else value


def load_cases() -> list[Case]:
    with CASES.open(newline="", encoding="utf-8") as handle:
        return [
            Case(
                case_id=row["case_id"],
                macro=row["macro"],
                raw_value=decode(row["raw_value"]),
                argument=row["argument"],
                expected=_parse(row["macro"], row["expected"]),
            )
            for row in csv.DictReader(handle)
        ]


def _parse(macro: str, expected: str) -> Any:
    return None if expected == NULL else PARSERS[macro](expected)


CASE_ROWS = load_cases()
CASE_IDS = [case.case_id for case in CASE_ROWS]


class Dispatcher:
    def __init__(self, target: str, namespace: dict[str, Any]) -> None:
        self.target = target
        self.namespace = namespace

    def dispatch(self, name: str) -> Callable[..., str]:
        return self.namespace[f"{self.target}__{name}"]


class MacroReturnError(Exception):
    def __init__(self, value: Any) -> None:
        super().__init__()
        self.value = value


class CompilerError(Exception):
    pass


class Exceptions:
    def raise_compiler_error(self, message: str) -> None:
        raise CompilerError(message)


def raise_return(value: Any) -> None:
    raise MacroReturnError(value)


def returning(macro: Callable[..., Any]) -> Callable[..., Any]:
    def call(*args: Any, **kwargs: Any) -> Any:
        try:
            return macro(*args, **kwargs)
        except MacroReturnError as stop:
            return stop.value

    return call


class Verbatim(str):
    def __html__(self) -> str:
        return self


def literal(macro: Callable[..., Any]) -> Callable[..., Verbatim]:
    def call(*args: Any, **kwargs: Any) -> Verbatim:
        return Verbatim(macro(*args, **kwargs))

    return call


def macro_namespace(
    target: str,
    dbt_adapter: bool = True,
    variables: dict[str, str] | None = None,
) -> dict[str, Any]:
    namespace: dict[str, Any] = {}
    environment = jinja2.Environment(extensions=["jinja2.ext.do"], autoescape=True)
    environment_globals: dict[str, Any] = environment.globals
    if dbt_adapter:
        environment_globals["adapter"] = Dispatcher(target, namespace)
    environment_globals["var"] = (variables or VARIABLES).__getitem__
    environment_globals["return"] = raise_return
    environment_globals["exceptions"] = Exceptions()
    for path in MACRO_FILES:
        module = environment.from_string(path.read_text(encoding="utf-8")).module
        for name in dir(module):
            if not name.startswith("_"):
                macro = getattr(module, name)
                namespace[name] = macro if "__" in name else returning(macro)
                if path == SQL_STRING_FILE:
                    environment_globals[name] = literal(namespace[name])
    return namespace


def payload_field(argument: str) -> str | int | list[str | int]:
    parts: list[str | int] = [
        int(part) if part.isdigit() else part for part in argument.split(",")
    ]
    return parts[0] if len(parts) == 1 else parts


QUERY = jinja2.Environment(autoescape=True).from_string(
    "select cases.case_id, {{ expression | safe }} as result "
    "from {{ table }} as cases where cases.{{ column }} = '{{ key }}'"
)


def value_query(namespace: dict[str, Any], macro: str) -> str:
    return QUERY.render(
        expression=namespace[macro]("cases.raw_value"),
        table="value_cases",
        column="macro",
        key=macro,
    )


def payload_query(namespace: dict[str, Any], case: Case) -> str:
    return QUERY.render(
        expression=namespace[PAYLOAD_MACRO](payload_field(case.argument), "cases"),
        table="payload_cases",
        column="case_id",
        key=case.case_id,
    )


@dataclass(frozen=True)
class Engine:
    target: str
    namespace: dict[str, Any]
    run: Callable[[str], list[tuple[Any, ...]]]

    def values(self, macro: str) -> dict[str, Any]:
        return {
            str(row[0]): row[1] for row in self.run(value_query(self.namespace, macro))
        }

    def payload(self, case: Case) -> Any:
        return self.run(payload_query(self.namespace, case))[0][1]


def load_postgres(connection: psycopg.Connection[Any]) -> Engine:
    connection.execute(
        "create temporary table value_cases (case_id text, macro text, raw_value text)"
    )
    connection.execute(
        "create temporary table payload_cases (case_id text, payload jsonb)"
    )
    with connection.cursor() as cursor:
        for case in CASE_ROWS:
            if case.macro == PAYLOAD_MACRO:
                cursor.execute(
                    "insert into payload_cases values (%s, %s::jsonb)",
                    (case.case_id, case.raw_value),
                )
            else:
                cursor.execute(
                    "insert into value_cases values (%s, %s, %s)",
                    (case.case_id, case.macro, case.raw_value),
                )

    def run(query: str) -> list[tuple[Any, ...]]:
        return connection.execute(query.encode()).fetchall()

    return Engine("postgres", macro_namespace("postgres"), run)


def load_duckdb(connection: duckdb.DuckDBPyConnection) -> Engine:
    connection.execute(
        "create table value_cases (case_id varchar, macro varchar, raw_value varchar)"
    )
    connection.execute("create table payload_cases (case_id varchar, payload varchar)")
    for case in CASE_ROWS:
        if case.macro == PAYLOAD_MACRO:
            connection.execute(
                "insert into payload_cases values (?, ?)",
                (case.case_id, case.raw_value),
            )
        else:
            connection.execute(
                "insert into value_cases values (?, ?, ?)",
                (case.case_id, case.macro, case.raw_value),
            )

    def run(query: str) -> list[tuple[Any, ...]]:
        return connection.execute(query).fetchall()

    return Engine("duckdb", macro_namespace("duckdb"), run)


@pytest.fixture(scope="module")
def postgres() -> Iterator[Engine]:
    connection = connect_postgres()
    with connection:
        yield load_postgres(connection)


@pytest.fixture(scope="module")
def duck() -> Iterator[Engine]:
    connection = duckdb.connect()
    try:
        yield load_duckdb(connection)
    finally:
        connection.close()


@pytest.fixture(params=TARGETS)
def engine(request: pytest.FixtureRequest) -> Engine:
    return request.getfixturevalue(
        "postgres" if request.param == "postgres" else "duck"
    )


def actual(engine: Engine, case: Case) -> Any:
    if case.macro == PAYLOAD_MACRO:
        return engine.payload(case)
    return engine.values(case.macro)[case.case_id]


def test_case_file_is_well_formed() -> None:
    assert len(CASE_IDS) == len(set(CASE_IDS))
    assert {case.macro for case in CASE_ROWS} == MACRO_NAMES
    for case in CASE_ROWS:
        assert case.case_id.startswith(f"{case.macro}_")
        assert (case.macro == PAYLOAD_MACRO) == bool(case.argument)


def test_every_macro_has_a_variant_per_target() -> None:
    for target in TARGETS:
        namespace = macro_namespace(target)
        for macro in MACRO_NAMES:
            assert callable(namespace[f"{target}__{macro}"])


@pytest.mark.parametrize("case", CASE_ROWS, ids=CASE_IDS)
def test_macros_match_the_case_file(case: Case, engine: Engine) -> None:
    assert actual(engine, case) == case.expected


LITERAL_QUERY = jinja2.Environment(autoescape=True).from_string(
    "select {{ expression | safe }} from "
    "(select '{{ literal | safe }}'{{ cast }} as {{ column }}) as cases"
)


def literal_result(
    engine: Engine, expression: str, literal: str, column: str = "raw_value"
) -> Any:
    cast = "::jsonb" if column == "payload" and engine.target == "postgres" else ""
    query = LITERAL_QUERY.render(
        expression=expression, literal=literal, column=column, cast=cast
    )
    return engine.run(query)[0][0]


@pytest.mark.parametrize("macro", ["compact_date", "day_month_year"])
def test_impossible_calendar_dates_raise_on_both_targets(
    macro: str, engine: Engine
) -> None:
    raw = "20240230" if macro == "compact_date" else "30/02/2024"
    with pytest.raises((psycopg.Error, duckdb.Error), match="out of range"):
        literal_result(engine, engine.namespace[macro]("cases.raw_value"), raw)


@pytest.mark.parametrize("macro", sorted(MACRO_NAMES))
@pytest.mark.parametrize("target", TARGETS)
def test_macros_without_an_adapter_render_the_postgres_variant(
    macro: str, target: str
) -> None:
    plain = macro_namespace(target, dbt_adapter=False)
    postgres = macro_namespace("postgres")
    arguments: tuple[Any, ...] = (
        ("a", "cases") if macro == PAYLOAD_MACRO else ("cases.raw_value",)
    )
    assert plain[macro](*arguments) == postgres[f"postgres__{macro}"](*arguments)


def test_json_numbers_differ_by_target(postgres: Engine, duck: Engine) -> None:
    big = '{"n":12345678901234567890.123456789}'
    pg_read = postgres.namespace[PAYLOAD_MACRO]("n", "cases")
    duck_read = duck.namespace[PAYLOAD_MACRO]("n", "cases")
    assert literal_result(postgres, pg_read, '{"n":1.50}', "payload") == "1.50"
    assert literal_result(duck, duck_read, '{"n":1.50}', "payload") == "1.5"
    expected = "12345678901234567890.123456789"
    assert literal_result(postgres, pg_read, big, "payload") == expected
    assert literal_result(duck, duck_read, big, "payload") != expected


def test_brazilian_number_limits_on_duckdb(postgres: Engine, duck: Engine) -> None:
    pg_number = postgres.namespace["brazilian_number"]("cases.raw_value")
    duck_number = duck.namespace["brazilian_number"]("cases.raw_value")
    precise = "0,123456789012"
    large = "10000000000000000000000000000,5"
    assert literal_result(postgres, pg_number, precise) == Decimal("0.123456789012")
    assert literal_result(duck, duck_number, precise) == Decimal("0.1234567890")
    assert literal_result(postgres, pg_number, large) == Decimal(
        "10000000000000000000000000000.5"
    )
    with pytest.raises(
        duckdb.ConversionException, match=r"Could not convert string .* to DECIMAL"
    ):
        literal_result(duck, duck_number, large)


@pytest.mark.parametrize("field", [-1, ["a", -2], ["a", 1, -1]])
@pytest.mark.parametrize("target", TARGETS)
def test_negative_payload_indexes_fail_at_compile_time(
    target: str, field: int | list[str | int]
) -> None:
    with pytest.raises(CompilerError, match="negative array index"):
        macro_namespace(target)[PAYLOAD_MACRO](field, "cases")


@pytest.mark.parametrize(
    "raw",
    ["2026-01-01-03", "2026-01-01-03:00", "2026-01-01 10:00:00Z UTC", "not a date"],
)
def test_ambiguous_timestamps_raise_on_both_targets(raw: str, engine: Engine) -> None:
    expression = engine.namespace["local_timestamp"]("cases.raw_value")
    with pytest.raises((psycopg.Error, duckdb.Error), match="invalid"):
        literal_result(engine, expression, raw)


@pytest.mark.parametrize(
    "raw",
    [
        "2026-01-01T10:00:00+16:00",
        "2026-01-01T10:00:00-16:00",
        "2026-01-01T10:00:00+99",
        "2026-01-01T10:00:00+03:60",
        "2026-01-01T10:00:00+03:30:60",
        "2026-01-01T10:00:00+03:3015",
        "2026-01-01T10:00:00+0330:15",
        "2026-01-01T10:00:00+03:0030",
        "2026-01-01+16:00",
        "2026-01-01T25:00:00Z",
    ],
)
def test_out_of_range_or_mixed_zones_raise_on_both_targets(
    raw: str, engine: Engine
) -> None:
    expression = engine.namespace["local_timestamp"]("cases.raw_value")
    with pytest.raises((psycopg.Error, duckdb.Error), match=r"invalid|out of range"):
        literal_result(engine, expression, raw)


@pytest.mark.parametrize(
    ("raw", "instant"),
    [
        ("2026-01-01T10:00:00+15:59:59", "2025-12-31T18:00:01+00:00"),
        ("2026-01-01T10:00:00-15:59", "2026-01-02T01:59:00+00:00"),
        ("2026-01-01T10:00:00", "2026-01-01T13:00:00+00:00"),
    ],
)
def test_zone_limits_and_naive_values_match_on_both_targets(
    raw: str, instant: str, engine: Engine
) -> None:
    expression = engine.namespace["local_timestamp"]("cases.raw_value")
    assert literal_result(engine, expression, raw) == datetime.fromisoformat(instant)


@pytest.mark.parametrize(
    "raw",
    [
        "EST",
        "BRT",
        "America/Sao_Paulo",
        "+3",
        "2026-01-01T10:00:00 EST",
        "2026-01-01T10:00:00 BRT",
        "2026-01-01T10:00:00 America/Sao_Paulo",
        "2026-01-01 America/Sao_Paulo",
        "2026-01-01T10:00:00+3",
        "2026-01-01T10:00:00-3",
        "2026-01-01T10:00:00+03:30.5",
        "2026-01-01T10:00:00+0.5",
        "2026-01-01 10:00:00 +3",
        "2026-01-01T10:00:00+033015",
        "2026-01-01T10:00:00-033015",
        "2026-01-01 +033015",
        "2026-01-01+033015",
        "01/02/2026 10:00:00Z",
        "20260101 10:00:00Z",
        "2026-01-01\n10:00:00Z",
        "2026-01-01\t10:00:00 -03:00",
        "garbage 2026-01-01T10:00:00Z",
    ],
)
def test_unrecognised_zone_tails_raise_on_both_targets(
    raw: str, engine: Engine
) -> None:
    expression = engine.namespace["local_timestamp"]("cases.raw_value")
    with pytest.raises((psycopg.Error, duckdb.Error), match="invalid timestamp zone"):
        literal_result(engine, expression, raw)


def test_a_missing_value_stays_null(engine: Engine) -> None:
    expression = engine.namespace["local_timestamp"]("null::text")
    assert literal_result(engine, expression, "x") is None


WHOLE = 12
WHOLE_NEGATIVE = 7
EXPONENT = 1000
EXACT_NUMBERS = [
    ("1500.00", Decimal("1500")),
    ("123456789012.345", Decimal("123456789012.345")),
    ("0.1234567891", Decimal("0.1234567891")),
    ("0.0000000001", Decimal("0.0000000001")),
    ("-12.5", Decimal("-12.5")),
    ("1234567890123456789012345678", Decimal("1234567890123456789012345678")),
    ("123456789012345678.1234567891", Decimal("123456789012345678.1234567891")),
]


@pytest.mark.parametrize(("token", "value"), EXACT_NUMBERS)
def test_payload_number_keeps_every_digit_on_both_targets(
    token: str, value: Decimal, engine: Engine
) -> None:
    expression = engine.namespace["payload_number"](["a", "b"], "cases")
    found = literal_result(engine, expression, f'{{"a":{{"b":{token}}}}}', "payload")
    assert found == value


def test_payload_text_loses_digits_past_a_double_on_duckdb(
    postgres: Engine, duck: Engine
) -> None:
    digits = "0.12345678901234567"
    pg_read = postgres.namespace[PAYLOAD_MACRO]("n", "cases")
    duck_read = duck.namespace[PAYLOAD_MACRO]("n", "cases")
    assert literal_result(postgres, pg_read, f'{{"n":{digits}}}', "payload") == digits
    assert literal_result(duck, duck_read, f'{{"n":{digits}}}', "payload") != digits
    exact = "123456789012345"
    assert literal_result(duck, duck_read, f'{{"n":{exact}}}', "payload") == exact


def test_payload_number_limits_on_duckdb(postgres: Engine, duck: Engine) -> None:
    pg_number = postgres.namespace["payload_number"]("n", "cases")
    duck_number = duck.namespace["payload_number"]("n", "cases")
    rounded = '{"n":1.00000000005}'
    assert literal_result(postgres, pg_number, rounded, "payload") == Decimal(
        "1.00000000005"
    )
    assert literal_result(duck, duck_number, rounded, "payload") == Decimal(
        "1.0000000001"
    )
    large = '{"n":10000000000000000000000000000.5}'
    assert literal_result(postgres, pg_number, large, "payload") == Decimal(
        "10000000000000000000000000000.5"
    )
    with pytest.raises(duckdb.Error, match="payload_number"):
        literal_result(duck, duck_number, large, "payload")


NOT_A_NUMBER: dict[str, tuple[type[Exception], str]] = {
    "postgres": (
        psycopg.errors.InvalidTextRepresentation,
        "invalid input syntax for type numeric",
    ),
    "duckdb": (duckdb.InvalidInputException, "payload_number: not a number"),
}
NOT_A_WHOLE_NUMBER: dict[str, tuple[type[Exception], str]] = {
    "postgres": (
        psycopg.errors.InvalidTextRepresentation,
        "invalid input syntax for type integer",
    ),
    "duckdb": (duckdb.InvalidInputException, "silver_integer: not a whole number"),
}
OUT_OF_INTEGER_RANGE: dict[str, tuple[type[Exception], str]] = {
    "postgres": (
        psycopg.errors.NumericValueOutOfRange,
        "out of range for type integer",
    ),
    "duckdb": (duckdb.ConversionException, "Could not convert string .* to INT32"),
}


@pytest.mark.parametrize("raw", ['"abc"', '""', "[1]", "true", '{"x":1}'])
def test_payload_number_rejects_what_is_not_a_number(raw: str, engine: Engine) -> None:
    expression = engine.namespace["payload_number"]("n", "cases")
    error, message = NOT_A_NUMBER[engine.target]
    with pytest.raises(error, match=message):
        literal_result(engine, expression, f'{{"n":{raw}}}', "payload")


@pytest.mark.parametrize("raw", ["null", '"12.5"'])
def test_payload_number_reads_null_and_numeric_strings(
    raw: str, engine: Engine
) -> None:
    expression = engine.namespace["payload_number"]("n", "cases")
    found = literal_result(engine, expression, f'{{"n":{raw}}}', "payload")
    assert found == (None if raw == "null" else Decimal("12.5"))


def test_payload_number_is_null_for_a_missing_key(engine: Engine) -> None:
    expression = engine.namespace["payload_number"](["a", 1], "cases")
    assert literal_result(engine, expression, '{"b":[1]}', "payload") is None
    assert literal_result(engine, expression, '{"a":[1,2.5]}', "payload") == Decimal(
        "2.5"
    )


@pytest.mark.parametrize("field", [-1, ["a", -2]])
@pytest.mark.parametrize("target", TARGETS)
def test_negative_number_indexes_fail_at_compile_time(
    target: str, field: int | list[str | int]
) -> None:
    with pytest.raises(CompilerError, match="negative array index"):
        macro_namespace(target)["payload_number"](field, "cases")


def test_silver_integer_reads_whole_numbers_and_null(engine: Engine) -> None:
    expression = engine.namespace["silver_integer"]("cases.raw_value")
    assert literal_result(engine, expression, "12") == WHOLE
    assert literal_result(engine, expression, "-7") == -WHOLE_NEGATIVE
    null = engine.namespace["silver_integer"]("null::text")
    assert literal_result(engine, null, "12") is None


@pytest.mark.parametrize("raw", ["12.5", "", "abc", "12.", "1.05"])
def test_silver_integer_rejects_what_is_not_a_whole_number(
    raw: str, engine: Engine
) -> None:
    expression = engine.namespace["silver_integer"]("cases.raw_value")
    error, message = NOT_A_WHOLE_NUMBER[engine.target]
    with pytest.raises(error, match=message):
        literal_result(engine, expression, raw)


def test_silver_integer_rejects_a_number_beyond_the_integer_range(
    engine: Engine,
) -> None:
    expression = engine.namespace["silver_integer"]("cases.raw_value")
    error, message = OUT_OF_INTEGER_RANGE[engine.target]
    with pytest.raises(error, match=message):
        literal_result(engine, expression, "3000000000")


def test_silver_integer_reads_a_json_exponent_on_both_targets(engine: Engine) -> None:
    expression = engine.namespace["silver_integer"](
        engine.namespace[PAYLOAD_MACRO]("n", "cases")
    )
    assert literal_result(engine, expression, '{"n":1e3}', "payload") == EXPONENT


def test_silver_integer_reads_zero_decimals_only_on_duckdb(
    postgres: Engine, duck: Engine
) -> None:
    pg_integer = postgres.namespace["silver_integer"]("cases.raw_value")
    duck_integer = duck.namespace["silver_integer"]("cases.raw_value")
    for raw in ("12.0", "12.000"):
        with pytest.raises(
            psycopg.errors.InvalidTextRepresentation,
            match="invalid input syntax for type integer",
        ):
            literal_result(postgres, pg_integer, raw)
        assert literal_result(duck, duck_integer, raw) == WHOLE


def test_duplicate_json_keys_read_differently_by_target(
    postgres: Engine, duck: Engine
) -> None:
    duplicated = '{"n":"first","n":"last"}'
    pg_read = postgres.namespace[PAYLOAD_MACRO]("n", "cases")
    duck_read = duck.namespace[PAYLOAD_MACRO]("n", "cases")
    assert literal_result(postgres, pg_read, duplicated, "payload") == "last"
    assert literal_result(duck, duck_read, duplicated, "payload") == "first"


QUOTED_VALUES = [
    "plain",
    "",
    "it's",
    "'",
    "''",
    "a'; drop table x; --",
    "back\\slash",
    "back\\'slash",
    "percent % and {{ braces }}",
    "s3://bucket'name/prefix'/",
    "caf\u00e9 \u65e5\u672c",
]


@pytest.mark.parametrize("value", QUOTED_VALUES)
def test_sql_string_round_trips_every_value_on_both_targets(
    value: str, engine: Engine
) -> None:
    literal = engine.namespace["sql_string"](value)
    assert engine.run(f"select {literal}")[0][0] == value


def test_sql_string_doubles_each_single_quote(engine: Engine) -> None:
    assert engine.namespace["sql_string"]("a'b") == "'a''b'"


def test_sql_string_quotes_a_number_as_text(engine: Engine) -> None:
    assert engine.namespace["sql_string"](12) == "'12'"
    assert engine.run(f"select {engine.namespace['sql_string'](12)}")[0][0] == "12"


def test_sql_string_refuses_none(engine: Engine) -> None:
    with pytest.raises(CompilerError, match="sql_string needs a value"):
        engine.namespace["sql_string"](None)


@pytest.mark.parametrize("target", TARGETS)
def test_the_source_timezone_is_quoted_as_a_string(target: str) -> None:
    namespace = macro_namespace(target, variables={"source_timezone": "Zone's"})
    assert "'Zone''s'" in namespace["local_timestamp"]("cases.raw_value")
