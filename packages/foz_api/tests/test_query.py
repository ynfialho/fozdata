"""Unit tests of the query builder and the OpenAPI document; no database."""

import base64
import csv
import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
from foz_api.core.errors import ApiError
from foz_api.core.query import (
    CNPJ_PATTERN,
    Cursor,
    Match,
    Ordering,
    SyncWindow,
    aggregate_query,
    cnpj_filter,
    coerce,
    decode_cursor,
    encode_cursor,
    lookup_query,
    page_limit,
    parse_filters,
    plan_rank,
    require_plan,
    sync_query,
    wants_ndjson,
)
from foz_api.http.server import openapi_text
from foz_datasets.registry import load_registry

REGISTRY = load_registry()
AWARDS = REGISTRY.get("awards")
MOMENT = datetime(2026, 12, 6, 12, 30, 15, 123456, tzinfo=UTC)
OPENAPI = Path(__file__).resolve().parents[3] / "api" / "openapi.json"
HTTP_BAD_REQUEST = 400
HTTP_UNPROCESSABLE = 422
HTTP_FORBIDDEN = 403
NDJSON_MAX = 50_000
JSON_MAX = 1000
DEFAULT = 100
PAGE = 10
TRANSFORM = Path(__file__).resolve().parents[3] / "transform"
NULL = "\\N"


def test_cursor_round_trips_with_microseconds_and_is_opaque() -> None:
    token = encode_cursor(Cursor(MOMENT, 42))
    assert "|" not in token
    assert "=" not in token
    assert decode_cursor(token) == Cursor(MOMENT, 42)


def test_cursors_issued_before_the_full_feed_keep_their_format() -> None:
    issued = "MjAyNi0xMi0wNlQxMjozMDoxNS4xMjM0NTYrMDA6MDB8NDI"
    assert encode_cursor(Cursor(MOMENT, 42)) == issued
    assert decode_cursor(issued) == Cursor(MOMENT, 42, full=False)


def test_a_cursor_of_the_full_feed_keeps_its_mark() -> None:
    position = Cursor(MOMENT, 42, full=True)
    assert decode_cursor(encode_cursor(position)) == position
    assert encode_cursor(position) != encode_cursor(Cursor(MOMENT, 42))


def packed(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode()).decode().rstrip("=")


@pytest.mark.parametrize(
    "token",
    [
        "",
        "!!",
        "bm90LWEtY3Vyc29y",
        "MjAyNi0wMS0wMXwx",
        packed("2026-01-01T00:00:00+00:00"),
        packed("2026-01-01T00:00:00+00:00|1|other"),
        packed("2026-01-01T00:00:00+00:00|1|"),
        packed("2026-01-01T00:00:00+00:00|1|full|full"),
    ],
)
def test_bad_cursors_are_400(token: str) -> None:
    with pytest.raises(ApiError) as caught:
        decode_cursor(token)
    assert caught.value.problem.status == HTTP_BAD_REQUEST


def test_sync_sql_pages_by_cursor_and_never_by_offset() -> None:
    window = SyncWindow(PAGE, 300.0, Cursor(MOMENT, 7), MOMENT)
    conditions = parse_filters(
        AWARDS, [("uf", "SP")], {"uf": "text"}, frozenset({"cursor"})
    )
    query = sync_query(AWARDS, window, conditions)
    assert "offset" not in query.sql.lower()
    assert "(updated_at, row_id) > ($3, $4)" in query.sql
    assert "ORDER BY updated_at, row_id LIMIT" in query.sql
    assert query.args[-1] == PAGE
    assert "internal_note" not in query.sql


def test_a_window_with_an_end_ignores_the_lag() -> None:
    query = sync_query(AWARDS, SyncWindow(PAGE, 300.0, through=MOMENT))
    assert "now()" not in query.sql
    assert query.args == (MOMENT, PAGE)


def test_lookup_sql_hides_tombstones_and_asks_one_extra_row() -> None:
    query = lookup_query(AWARDS, Match(["supplier_cnpj", "buyer_cnpj"], "x"), limit=5)
    assert "deleted_at" in query.sql
    assert '"supplier_cnpj" = $1 OR "buyer_cnpj" = $1' in query.sql
    assert query.args == ("x", 6)


def test_only_registered_filters_are_accepted() -> None:
    reserved = frozenset({"limit"})
    for name in ["description", "row_id", "deleted_at", "uf__in"]:
        with pytest.raises(ApiError) as caught:
            parse_filters(AWARDS, [(name, "x")], {}, reserved)
        assert caught.value.problem.status == HTTP_UNPROCESSABLE
    parsed = parse_filters(AWARDS, [("awarded_at__lte", "2026-01-01")], {}, reserved)
    assert parsed[0].operator == "<="


def test_plan_order_and_unknown_plans() -> None:
    assert plan_rank("free") < plan_rank("essential") < plan_rank("scale")
    assert plan_rank("custom-plan") == plan_rank("free")
    pro = AWARDS.model_copy(update={"min_plan": "pro"})
    require_plan(pro, "scale")
    with pytest.raises(ApiError) as caught:
        require_plan(pro, "essential")
    assert caught.value.problem.status == HTTP_FORBIDDEN


def test_formats_and_limits() -> None:
    assert wants_ndjson("application/x-ndjson")
    assert wants_ndjson("text/html, application/x-ndjson;q=0.9")
    assert not wants_ndjson("application/json")
    assert page_limit(None, ndjson=False) == DEFAULT
    assert page_limit(NDJSON_MAX, ndjson=True) == NDJSON_MAX
    with pytest.raises(ApiError):
        page_limit(JSON_MAX + 1, ndjson=False)


def test_openapi_file_is_current_and_has_a_schema_per_dataset() -> None:
    assert OPENAPI.read_text("utf-8") == openapi_text()
    document = json.loads(OPENAPI.read_text("utf-8"))
    schemas = document["components"]["schemas"]
    for spec in REGISTRY:
        name = "".join(part.title() for part in spec.name.split("_"))
        assert set(schemas[f"{name}Record"]["properties"]) >= set(spec.fields)
        assert f"/v1/datasets/{spec.name}" in document["paths"]
        assert "coverage" in schemas[f"{name}Page"]["required"]
        route = document["paths"][f"/v1/datasets/{spec.name}"]["get"]
        assert {"403", "503", "504"} <= set(route["responses"])
        assert "history" in {item["name"] for item in route["parameters"]}
        pruned = spec.hot_window is not None or spec.pruned_with is not None
        assert ("history-required" in route["description"]) is pruned
    assert set(schemas["Coverage"]["required"]) == {
        "scope",
        "partial",
        "window",
        "through",
    }
    assert "Problem" in schemas
    assert document["security"] == [{"bearerAuth": []}]


def test_timestamps_follow_the_column_type() -> None:
    aware = datetime(2026, 1, 1, 12, tzinfo=UTC)
    naive = datetime(2026, 1, 1, 12)
    assert coerce("2026-01-01T12:00:00", "timestamp with time zone", "f") == aware
    assert coerce("2026-01-01T12:00:00", "timestamp without time zone", "f") == naive
    offset = "2026-01-01T09:00:00-03:00"
    assert coerce(offset, "timestamp without time zone", "f") == naive
    assert coerce(offset, "timestamp with time zone", "f") == aware


def test_lookup_sql_orders_then_breaks_ties_by_primary_key() -> None:
    query = lookup_query(
        AWARDS,
        Match(["supplier_cnpj"], "x", null_columns=["cancelled_at"]),
        limit=PAGE,
        ordering=[Ordering("awarded_at", descending=True, nulls_last=True)],
    )
    assert '"cancelled_at" IS NULL' in query.sql
    assert (
        'ORDER BY "awarded_at" DESC NULLS LAST, "procurement_id", "item_no", '
        '"supplier_cnpj" LIMIT $2'
    ) in query.sql
    assert query.args == ("x", PAGE + 1)


def test_aggregate_sql_sums_and_counts_live_rows_with_bound_values() -> None:
    query = aggregate_query(
        AWARDS,
        Match(["supplier_cnpj"], "x'; DROP TABLE y; --", ["cancelled_at"]),
        total="total_value",
        distinct="buyer_cnpj",
    )
    assert query.sql == (
        'SELECT coalesce(sum("total_value"), 0) AS total, '
        'count(DISTINCT "buyer_cnpj") AS distinct_count FROM gold.awards WHERE '
        '("supplier_cnpj" = $1) AND "deleted_at" IS NULL AND "cancelled_at" IS NULL'
    )
    assert query.args == ("x'; DROP TABLE y; --",)


def test_queries_reject_columns_outside_the_dataset_fields() -> None:
    match = Match(["supplier_cnpj"], "x")
    with pytest.raises(ValueError, match="internal_note"):
        aggregate_query(AWARDS, match, total="internal_note", distinct="buyer_cnpj")
    with pytest.raises(ValueError, match="row_id"):
        lookup_query(AWARDS, match, limit=1, ordering=[Ordering("row_id")])
    with pytest.raises(ValueError, match="deleted_at"):
        lookup_query(AWARDS, Match(["supplier_cnpj"], "x", ["deleted_at"]), limit=1)


def macro_cases() -> list[tuple[str, str]]:
    with (TRANSFORM / "tests" / "fixtures" / "parsing_cases.csv").open() as file:
        rows = list(csv.DictReader(file))
    return [
        (row["raw_value"], row["expected"]) for row in rows if row["macro"] == "cnpj"
    ]


def test_the_cnpj_filter_follows_the_cnpj_macro() -> None:
    macros = (TRANSFORM / "macros" / "parsing.sql").read_text()
    body = macros.split("macro postgres__cnpj(")[1].split("endmacro")[0]
    assert "'[^0-9A-Za-z]'" in body
    assert f"~ '{CNPJ_PATTERN.pattern}'" in body


@pytest.mark.parametrize(("sent", "expected"), macro_cases())
def test_the_cnpj_filter_reads_text_as_the_macro_does(sent: str, expected: str) -> None:
    value = "" if sent == NULL else sent
    if expected == NULL:
        with pytest.raises(ApiError, match="14 characters") as caught:
            cnpj_filter(value, "=", "buyer_cnpj")
        assert caught.value.problem.status == HTTP_UNPROCESSABLE
    else:
        assert cnpj_filter(value, "=", "buyer_cnpj") == expected


def test_only_cnpj_columns_are_read_as_a_cnpj() -> None:
    reserved: frozenset[str] = frozenset()
    params = [("supplier_cnpj", "12.abc.345/01de-35"), ("uf", "s.p")]
    parsed = parse_filters(AWARDS, params, {}, reserved)
    assert [condition.value for condition in parsed] == ["12ABC34501DE35", "s.p"]


@pytest.mark.parametrize(
    ("sent", "operator", "expected"),
    [
        ("12.abc.345", ">=", "12ABC345"),
        ("12.abc.345", "<=", "12ABC345ZZZZ99"),
        ("12.ABC.345/01DE", ">=", "12ABC34501DE"),
        ("12.ABC.345/01DE", "<=", "12ABC34501DE99"),
        (" 12.ABC.345/01DE-35 ", "<=", "12ABC34501DE35"),
        ("\t11222333000181\n", "=", "11222333000181"),
        ("11 222 333 0001 81", "=", "11222333000181"),
    ],
)
def test_a_cnpj_bound_is_a_root_a_branch_or_a_cnpj(
    sent: str, operator: str, expected: str
) -> None:
    assert cnpj_filter(sent, operator, "buyer_cnpj") == expected


@pytest.mark.parametrize("operator", [">=", "<=", "="])
@pytest.mark.parametrize(
    "sent",
    [
        "",
        "1",
        "null",
        "None",
        "undefined",
        "1122233",
        "112223330",
        "11222333000",
        "1122233300018",
        "112223330001811",
        "112223330001AB",
        "11222333%",
        "11222333*",
        "11222333,11222334",
        "11222333_",
        "11222333\t0001",
        "1122233é",
    ],
)
def test_any_other_cnpj_bound_is_a_422(sent: str, operator: str) -> None:
    with pytest.raises(ApiError, match="buyer_cnpj takes a CNPJ") as caught:
        cnpj_filter(sent, operator, "buyer_cnpj")
    assert caught.value.problem.status == HTTP_UNPROCESSABLE
