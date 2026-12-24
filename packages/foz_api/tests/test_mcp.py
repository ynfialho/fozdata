"""Tests of the MCP server at ``/mcp``: the SDK client in process, over HTTP."""

from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from http import HTTPStatus
from inspect import Parameter, signature
from typing import Any
from urllib.parse import urlencode

import anyio
import httpx2
import pytest
from api_testing import Reply, call, post_json
from api_testing.gold import BUYER, OTHER, SUPPLIER, Batch, Gold, make_gold
from api_testing.stack import RECORDS_ROUTE, Stack
from fastapi import FastAPI
from foz_api.core.catalog import Catalog, CatalogDataset
from foz_api.core.query import DEFAULT_LIMIT, coerce
from foz_api.http.app import MCP_PATH
from foz_api.http.routes.catalog import install_catalog_routes
from foz_api.http.routes.exports import install_export_routes
from foz_api.mcp import tools
from foz_api.mcp.server import (
    INTRODUCTION,
    app_catalog,
    app_column_types,
    build_server,
    install_mcp,
    summary_of,
)
from foz_api.mcp.tools import (
    TOOLS,
    ToolDeps,
    ToolSpec,
    describe_dataset,
    get_company,
    query_dataset,
)
from foz_api.mcp.tools.arguments import ToolArguments
from foz_api.mcp.tools.describe_dataset import (
    describe_dataset_tool,
    example_path,
    sample_value,
)
from foz_api.mcp.tools.search_catalog import NAME, search
from foz_common.clock import zone_of
from foz_datasets.registry import DatasetRegistry, load_registry
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.server.mcpserver import MCPServer
from mcp.types import TextContent

pytestmark = pytest.mark.anyio

BASE = "http://testserver"
LIST_TOOLS = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
BAD_KEY = "foz_test_" + "x" * 40
ZONE = zone_of("America/Sao_Paulo")
AT = datetime(2026, 12, 17, 15, tzinfo=UTC)
NEW_YEAR_UTC = datetime(2026, 1, 1, 1, 30, tzinfo=UTC)


@pytest.fixture
async def gold(stack: Stack) -> AsyncGenerator[Gold]:
    made = await make_gold(stack)
    install_catalog_routes(stack.app, made.registry)
    install_export_routes(stack.app, made.registry)
    install_mcp(
        stack.app,
        app_catalog(stack.app, made.registry),
        made.registry,
        app_column_types(stack.app),
        ZONE,
    )
    async with stack.app.router.lifespan_context(stack.app):
        yield made


@asynccontextmanager
async def connect(app: FastAPI, key: str) -> AsyncGenerator[Client]:
    http = httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app),
        base_url=BASE,
        headers={"Authorization": f"Bearer {key}"},
    )
    async with (
        http,
        Client(streamable_http_client(BASE + MCP_PATH, http_client=http)) as client,
    ):
        yield client


def found_names(result: Any) -> list[str]:
    content: dict[str, Any] = result.structured_content
    return [item["name"] for item in content["data"]]


async def test_lists_the_registered_tools(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        listed = await client.list_tools()
    tools = {tool.name: tool for tool in listed.tools}
    assert set(tools) == {spec.name for spec in TOOLS}
    annotations = tools[NAME].annotations
    assert annotations is not None
    assert annotations.read_only_hint is True
    assert "query" in tools[NAME].input_schema["properties"]


async def test_search_catalog_returns_the_rest_catalog(gold: Gold) -> None:
    issued = await gold.stack.key()
    rest = await call(gold.stack.app, "/v1/catalog", key=issued.key)
    assert rest.status == HTTPStatus.OK
    async with connect(gold.stack.app, issued.key) as client:
        everything = await client.call_tool(NAME, {})
    assert everything.is_error is False
    assert everything.structured_content == rest.json()


async def test_search_catalog_filters_by_every_word(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        awards = await client.call_tool(NAME, {"query": "AWARDS"})
        supplier = await client.call_tool(NAME, {"query": "supplier_cnpj awards"})
        nothing = await client.call_tool(NAME, {"query": "no_such_word"})
    assert found_names(awards) == ["awards"]
    assert found_names(supplier) == ["awards"]
    assert found_names(nothing) == []
    found = awards.structured_content
    assert found is not None
    fields = [field["name"] for field in found["data"][0]["fields"]]
    assert "internal_note" not in fields


async def test_a_missing_key_gets_a_real_401(gold: Gold) -> None:
    reply = await call(gold.stack.app, MCP_PATH, method="POST")
    assert reply.status == HTTPStatus.UNAUTHORIZED
    assert reply.headers["content-type"] == "application/problem+json"
    assert reply.headers["www-authenticate"].startswith("Bearer")


async def test_an_unknown_key_gets_a_real_401(gold: Gold) -> None:
    reply = await post_json(gold.stack.app, MCP_PATH, BAD_KEY, LIST_TOOLS)
    assert reply.status == HTTPStatus.UNAUTHORIZED
    assert reply.json()["type"].endswith("unauthorized")


async def test_an_unknown_key_gets_401_over_an_http_client(gold: Gold) -> None:
    http = httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=gold.stack.app), base_url=BASE
    )
    async with http:
        reply = await http.post(
            MCP_PATH,
            json=LIST_TOOLS,
            headers={
                "Authorization": f"Bearer {BAD_KEY}",
                "Accept": "application/json, text/event-stream",
            },
        )
    assert reply.status_code == HTTPStatus.UNAUTHORIZED


async def test_each_request_takes_a_rate_limit_token(gold: Gold) -> None:
    plan = await gold.stack.plan(requests_per_second=0.001, burst=1)
    issued = await gold.stack.key(plan)
    first = await post_json(gold.stack.app, MCP_PATH, issued.key, LIST_TOOLS)
    second = await post_json(gold.stack.app, MCP_PATH, issued.key, LIST_TOOLS)
    assert first.status != HTTPStatus.TOO_MANY_REQUESTS
    assert "ratelimit-remaining" in first.headers
    assert second.status == HTTPStatus.TOO_MANY_REQUESTS
    assert "retry-after" in second.headers


async def test_a_spent_quota_still_lists_tools_and_searches(gold: Gold) -> None:
    tiny = await gold.stack.plan(requests_per_second=100, burst=100, records=5)
    issued = await gold.stack.key(tiny)
    spent = await call(gold.stack.app, f"{RECORDS_ROUTE}?n=6", key=issued.key)
    assert spent.status == HTTPStatus.OK
    blocked = await call(gold.stack.app, f"{RECORDS_ROUTE}?n=1", key=issued.key)
    assert blocked.status == HTTPStatus.PAYMENT_REQUIRED
    http = httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=gold.stack.app), base_url=BASE
    )
    async with http:
        listed = await http.post(
            MCP_PATH,
            json=LIST_TOOLS,
            headers={
                "Authorization": f"Bearer {issued.key}",
                "Accept": "application/json, text/event-stream",
            },
        )
    assert listed.status_code == HTTPStatus.OK
    async with connect(gold.stack.app, issued.key) as client:
        tools = await client.list_tools()
        found = await client.call_tool(NAME, {"query": "awards"})
    assert [tool.name for tool in tools.tools] == [spec.name for spec in TOOLS]
    assert found.is_error is False
    assert found_names(found) == ["awards"]


def dataset_of(name: str) -> CatalogDataset:
    return CatalogDataset(
        name=name,
        primary_key=[],
        entity_keys=[],
        filters=[],
        available=True,
        fields=[],
        sync_fields=[],
        min_plan="free",
        sources=["src"],
        license="CC-BY",
        attribution="",
        redistributable=False,
        routes=[],
    )


def test_search_with_an_empty_query_keeps_every_dataset() -> None:
    catalog = Catalog(data=[dataset_of(name) for name in ("one", "two")])
    assert search(catalog, "  ") == catalog
    assert [item.name for item in search(catalog, "TWO cc-by").data] == ["two"]


async def test_describe_dataset_returns_the_registry_structure(gold: Gold) -> None:
    issued = await gold.stack.key()
    spec = gold.registry.get("awards")
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(describe_dataset.NAME, {"name": "awards"})
    assert reply.is_error is False
    found = reply.structured_content
    assert found is not None
    assert [field["name"] for field in found["fields"]] == list(spec.fields)
    assert found["license"] == spec.license
    assert found["attribution"] == spec.attribution
    assert found["sources"] == list(spec.sources)
    assert found["hot_window"] == {
        "column": "awarded_at",
        "months": 12,
        "null_is_hot": False,
    }
    assert found["example_path"].startswith("/v1/datasets/awards?")
    assert found["example_path"].endswith(f"&limit={DEFAULT_LIMIT}")


async def test_describe_dataset_without_a_hot_window_is_null(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(describe_dataset.NAME, {"name": "company"})
    assert reply.is_error is False
    found = reply.structured_content
    assert found is not None
    assert found["hot_window"] is None


async def test_every_example_path_returns_200(gold: Gold) -> None:
    roomy = await gold.stack.plan(requests_per_second=100, burst=100)
    issued = await gold.stack.key(roomy)
    async with connect(gold.stack.app, issued.key) as client:
        for name in gold.registry.names():
            reply = await client.call_tool(describe_dataset.NAME, {"name": name})
            found = reply.structured_content
            assert found is not None
            assert found["available"] is True
            rest = await call(gold.stack.app, found["example_path"], key=issued.key)
            assert rest.status == HTTPStatus.OK, (name, found["example_path"])


async def test_describe_dataset_unknown_name_lists_the_valid_names(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(describe_dataset.NAME, {"name": "no_such"})
    assert reply.is_error is True
    block = reply.content[0]
    assert isinstance(block, TextContent)
    assert "no_such" in block.text
    for name in gold.registry.names():
        assert name in block.text


def test_a_temporal_filter_starts_at_the_hot_window() -> None:
    spec = load_registry().get("procurements")
    path = example_path(spec, {"buyer_cnpj": "timestamp with time zone"}, AT, ZONE)
    assert (
        path
        == f"/v1/datasets/procurements?buyer_cnpj__gte=2025-12-01&limit={DEFAULT_LIMIT}"
    )


def test_a_temporal_filter_without_a_window_starts_30_days_back() -> None:
    spec = load_registry().get("company")
    path = example_path(spec, {"uf": "date"}, AT, ZONE)
    assert path == f"/v1/datasets/company?uf__gte=2026-11-17&limit={DEFAULT_LIMIT}"


def test_the_hot_window_start_is_the_local_month_at_the_edge_of_the_day() -> None:
    spec = load_registry().get("procurements")
    types = {"buyer_cnpj": "timestamp with time zone"}
    local = example_path(spec, types, NEW_YEAR_UTC, ZONE)
    utc = example_path(spec, types, NEW_YEAR_UTC, UTC)
    assert (
        local
        == f"/v1/datasets/procurements?buyer_cnpj__gte=2024-12-01&limit={DEFAULT_LIMIT}"
    )
    assert (
        utc
        == f"/v1/datasets/procurements?buyer_cnpj__gte=2025-01-01&limit={DEFAULT_LIMIT}"
    )


def test_the_recent_days_fallback_counts_from_the_local_date() -> None:
    spec = load_registry().get("company")
    path = example_path(spec, {"uf": "date"}, NEW_YEAR_UTC, ZONE)
    assert path == f"/v1/datasets/company?uf__gte=2025-12-01&limit={DEFAULT_LIMIT}"


def test_a_naive_instant_has_no_local_date() -> None:
    spec = load_registry().get("procurements")
    with pytest.raises(ValueError, match="naive"):
        example_path(spec, {"buyer_cnpj": "date"}, datetime(2026, 1, 1, 1, 30), ZONE)


async def test_the_describe_tool_reads_the_clock_in_the_local_zone() -> None:
    registry = load_registry()
    spec = registry.get("procurements")

    async def read() -> Catalog:
        return Catalog(data=[dataset_of(spec.name)])

    async def read_types() -> Mapping[str, Mapping[str, str]]:
        return {spec.name: {"buyer_cnpj": "timestamp with time zone"}}

    tool = describe_dataset_tool(read, read_types, registry, lambda: NEW_YEAR_UTC, ZONE)
    described = await tool(spec.name)
    assert described.example_path.endswith(
        f"buyer_cnpj__gte=2024-12-01&limit={DEFAULT_LIMIT}"
    )


def test_an_unknown_or_missing_type_gives_no_filter() -> None:
    spec = load_registry().get("procurements")
    base = f"/v1/datasets/procurements?limit={DEFAULT_LIMIT}"
    assert example_path(spec, {}, AT, ZONE) == base
    assert example_path(spec, {"buyer_cnpj": "jsonb"}, AT, ZONE) == base


@pytest.mark.parametrize(
    "sql_type",
    [
        "smallint",
        "bigint",
        "numeric",
        "double precision",
        "boolean",
        "text",
        "character varying",
    ],
)
def test_sample_values_are_accepted_by_the_query_coercion(sql_type: str) -> None:
    sample = sample_value(sql_type)
    assert sample is not None
    coerce(sample, sql_type, "example")


def test_sample_value_is_none_for_an_unknown_type() -> None:
    assert sample_value("jsonb") is None


NUMBER_OF_AWARDS = 15
CANCELLED = 2
LIVE_AWARDS = NUMBER_OF_AWARDS - CANCELLED
AWARD_VALUE = Decimal("10.5")
SANCTION_ROWS = 2
RECENT = 10
COUNTERPARTIES = 2
UNDATED_LIVE = 3
PUNCTUATED = "11.222.333/0001-81"
ALPHANUMERIC = "12ABC34501DE35"
WRONG_DIGITS = "11222333000182"
CNPJ_ROWS = 2
BAD_DIGITS = "11222333000182"
OVERSHOOT = 6
SMALL_QUOTA = 4


async def seed_company(gold: Gold) -> None:
    await gold.stack.pool.execute(
        "INSERT INTO gold.company (cnpj, legal_name, uf, source_name, "
        "source_record_id, run_id) VALUES ($1, 'ACME', 'SP', 'receita_cnpj', '1', 'r')",
        SUPPLIER,
    )
    await gold.insert_awards(NUMBER_OF_AWARDS, datetime.now(UTC))
    await gold.stack.pool.execute(
        "UPDATE gold.awards SET cancelled_at = now() WHERE procurement_id IN "
        "('p000000', 'p000001')"
    )
    await gold.stack.pool.execute(
        "UPDATE gold.awards SET buyer_cnpj = $1 WHERE procurement_id = 'p000005'",
        OTHER,
    )
    await gold.stack.pool.execute(
        "UPDATE gold.awards SET awarded_at = NULL WHERE procurement_id = 'p000002'"
    )
    for number in range(SANCTION_ROWS):
        await gold.stack.pool.execute(
            "INSERT INTO gold.sanctions (sanction_id, supplier_cnpj, sanction_list, "
            "source_name, source_record_id, run_id) VALUES ($1, $2, 'CEIS', "
            "'cgu_sanctions', $1, 'r')",
            f"s{number}",
            SUPPLIER,
        )


def tool_text(reply: Any) -> str:
    block = reply.content[0]
    assert isinstance(block, TextContent)
    return block.text


async def test_get_company_returns_the_record_and_the_summary(gold: Gold) -> None:
    await seed_company(gold)
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    assert reply.is_error is False
    found = reply.structured_content
    assert found is not None
    assert found["company"]["cnpj"] == SUPPLIER
    assert found["company"]["legal_name"] == "ACME"
    assert Decimal(found["awards"]["total_value"]) == AWARD_VALUE * LIVE_AWARDS
    assert found["awards"]["counterparties"] == COUNTERPARTIES
    assert [award["procurement_id"] for award in found["awards"]["recent"]] == [
        f"p{number:06d}" for number in range(NUMBER_OF_AWARDS - 1, 4, -1)
    ]
    assert all(award["cancelled_at"] is None for award in found["awards"]["recent"])
    assert [row["sanction_id"] for row in found["sanctions"]] == ["s0", "s1"]
    assert found["partial"] is False
    assert "internal_note" not in found["company"]
    assert set(found["company"]) == set(gold.registry.get("company").fields)
    assert set(found["sanctions"][0]) == set(gold.registry.get("sanctions").fields)
    metered = 1 + RECENT + SANCTION_ROWS
    assert await gold.stack.meter.month_records(issued.account_id) == metered


async def test_get_company_matches_the_rest_routes(gold: Gold) -> None:
    await seed_company(gold)
    roomy = await gold.stack.plan(requests_per_second=100, burst=100)
    issued = await gold.stack.key(roomy)
    hub = await call(gold.stack.app, f"/v1/companies/{SUPPLIER}", key=issued.key)
    sanctions = await call(
        gold.stack.app, f"/v1/companies/{SUPPLIER}/sanctions", key=issued.key
    )
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    found = reply.structured_content
    assert found is not None
    assert found["company"] == hub.json()
    assert found["sanctions"] == sanctions.json()["data"]


async def test_get_company_accepts_a_punctuated_cnpj(gold: Gold) -> None:
    await seed_company(gold)
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": PUNCTUATED})
    assert reply.is_error is False
    found = reply.structured_content
    assert found is not None
    assert found["company"]["cnpj"] == SUPPLIER


async def test_get_company_rejects_bad_check_digits(gold: Gold) -> None:
    await seed_company(gold)
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": BAD_DIGITS})
    assert reply.is_error is True
    assert "Invalid CNPJ" in tool_text(reply)
    assert await gold.stack.meter.month_records(issued.account_id) == 0


async def test_get_company_rejects_a_malformed_cnpj(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": "123"})
    assert reply.is_error is True
    assert "Invalid CNPJ" in tool_text(reply)


async def test_get_company_unknown_cnpj_is_an_error_and_free(gold: Gold) -> None:
    await seed_company(gold)
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": BUYER})
    assert reply.is_error is True
    assert "No company has that CNPJ" in tool_text(reply)
    assert await gold.stack.meter.month_records(issued.account_id) == 0


async def test_get_company_with_a_spent_quota_gets_the_rest_402_message(
    gold: Gold,
) -> None:
    await seed_company(gold)
    tiny = await gold.stack.plan(requests_per_second=100, burst=100, records=5)
    issued = await gold.stack.key(tiny)
    await call(gold.stack.app, f"{RECORDS_ROUTE}?n={OVERSHOOT}", key=issued.key)
    blocked = await call(gold.stack.app, f"{RECORDS_ROUTE}?n=1", key=issued.key)
    assert blocked.status == HTTPStatus.PAYMENT_REQUIRED
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    assert reply.is_error is True
    assert blocked.json()["detail"] in tool_text(reply)
    assert await gold.stack.meter.month_records(issued.account_id) == OVERSHOOT


async def test_get_company_stops_reading_when_the_quota_runs_out(gold: Gold) -> None:
    await seed_company(gold)
    small = await gold.stack.plan(
        requests_per_second=100, burst=100, records=SMALL_QUOTA
    )
    issued = await gold.stack.key(small)
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    assert reply.is_error is False
    found = reply.structured_content
    assert found is not None
    assert found["partial"] is True
    assert found["company"]["cnpj"] == SUPPLIER
    assert found["sanctions"] == []
    assert await gold.stack.meter.month_records(issued.account_id) == SMALL_QUOTA
    async with connect(gold.stack.app, issued.key) as client:
        again = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    assert again.is_error is True
    assert "quota" in tool_text(again)


async def test_get_company_lists_undated_awards_after_dated_ones(gold: Gold) -> None:
    await seed_company(gold)
    await gold.stack.pool.execute(
        "DELETE FROM gold.awards WHERE procurement_id NOT IN "
        "('p000002', 'p000003', 'p000004')"
    )
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    found = reply.structured_content
    assert found is not None
    assert [award["procurement_id"] for award in found["awards"]["recent"]] == [
        "p000004",
        "p000003",
        "p000002",
    ]
    assert found["awards"]["total_value"] == str(AWARD_VALUE * UNDATED_LIVE)


async def test_get_company_with_no_awards_has_a_zero_summary(gold: Gold) -> None:
    await seed_company(gold)
    await gold.stack.pool.execute("DELETE FROM gold.awards")
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    found = reply.structured_content
    assert found is not None
    assert Decimal(found["awards"]["total_value"]) == 0
    assert found["awards"]["counterparties"] == 0
    assert found["awards"]["recent"] == []
    assert found["partial"] is False


def server_for(registry: DatasetRegistry) -> MCPServer:
    async def readers() -> Mapping[str, Mapping[str, str]]:
        return {}

    deps = ToolDeps(
        catalog=lambda: pytest.fail("not read"),
        column_types=readers,
        registry=registry,
        zone=ZONE,
        caller=lambda ctx: pytest.fail("not called"),
        feeds=lambda: pytest.fail("not called"),
    )
    return build_server(deps)


def tool_names(registry: DatasetRegistry) -> list[str]:
    return [tool.name for tool in anyio.run(server_for(registry).list_tools)]


def without(name: str) -> DatasetRegistry:
    registry = load_registry()
    return DatasetRegistry([spec for spec in registry if spec.name != name])


def test_get_company_is_listed_with_the_three_datasets() -> None:
    assert get_company.NAME in tool_names(load_registry())


@pytest.mark.parametrize("missing", get_company.REQUIRES)
def test_get_company_is_not_listed_without_one_of_its_datasets(missing: str) -> None:
    names = tool_names(without(missing))
    assert get_company.NAME not in names
    assert NAME in names


def test_every_tool_is_named_and_described_in_the_instructions() -> None:
    instructions = server_for(load_registry()).instructions
    assert instructions is not None
    assert INTRODUCTION in instructions
    for spec in TOOLS:
        assert spec.description.strip(), f"{spec.name} has no description"
        assert f"- {spec.name}: {summary_of(spec)}" in instructions


def test_the_instructions_start_with_the_catalog_tool() -> None:
    instructions = server_for(load_registry()).instructions
    assert instructions is not None
    assert f"Start with {NAME} to find a dataset" in instructions
    assert NAME in {spec.name for spec in TOOLS}


def test_the_instructions_list_exactly_the_registered_tools() -> None:
    registry = without(get_company.COMPANY)
    instructions = server_for(registry).instructions
    assert instructions is not None
    listed = [
        line.removeprefix("- ").split(":")[0]
        for line in instructions.splitlines()
        if line.startswith("- ")
    ]
    assert listed == tool_names(registry)
    assert get_company.NAME not in listed


def test_a_new_tool_reaches_the_instructions_without_editing_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    extra = ToolSpec(
        "extra_tool",
        "An extra tool",
        "Does something extra. Returns no rows.",
        lambda deps: lambda: None,
        ToolArguments,
    )
    monkeypatch.setattr(tools, "TOOLS", (*TOOLS, extra))
    instructions = server_for(load_registry()).instructions
    assert instructions is not None
    assert "- extra_tool: Does something extra." in instructions


def test_the_summary_is_the_first_sentence() -> None:
    spec = ToolSpec(
        "a", "A", "First one. Second one.", lambda deps: lambda: None, ToolArguments
    )
    one = ToolSpec("b", "B", "Only one.", lambda deps: lambda: None, ToolArguments)
    assert summary_of(spec) == "First one."
    assert summary_of(one) == "Only one."


async def test_a_failing_aggregate_is_an_error_and_meters_nothing(
    gold: Gold, monkeypatch: pytest.MonkeyPatch
) -> None:
    await seed_company(gold)

    def broken(*_args: object, **_kwargs: object) -> None:
        msg = "aggregate failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(get_company, "aggregate_query", broken)
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(get_company.NAME, {"cnpj": SUPPLIER})
    assert reply.is_error is True
    assert "get_company" in tool_text(reply)
    assert await gold.stack.meter.month_records(issued.account_id) == 0


def server_deps(registry: DatasetRegistry) -> ToolDeps:
    async def readers() -> Mapping[str, Mapping[str, str]]:
        return {}

    return ToolDeps(
        catalog=lambda: pytest.fail("not read"),
        column_types=readers,
        registry=registry,
        zone=ZONE,
        caller=lambda ctx: pytest.fail("not called"),
        feeds=lambda: pytest.fail("not called"),
    )


@pytest.mark.parametrize("spec", TOOLS, ids=lambda spec: spec.name)
async def test_every_tool_refuses_an_unknown_argument(
    gold: Gold, spec: ToolSpec
) -> None:
    issued = await gold.stack.key()

    async with connect(gold.stack.app, issued.key) as client:
        listed = await client.list_tools()
        reply = await client.call_tool(spec.name, {"no_such_argument": "1"})

    schema = next(t for t in listed.tools if t.name == spec.name).input_schema
    assert schema["additionalProperties"] is False
    assert reply.is_error is True
    text = tool_text(reply)
    assert "Unknown argument 'no_such_argument'" in text
    if spec.name != query_dataset.NAME:
        assert "filters" not in text
        for name in spec.arguments.model_fields:
            assert f"`{name}`" in text
    assert await gold.stack.meter.month_records(issued.account_id) == 0


@pytest.mark.parametrize("spec", TOOLS, ids=lambda spec: spec.name)
def test_a_tool_takes_the_fields_of_its_argument_model(spec: ToolSpec) -> None:
    built = signature(spec.build(server_deps(load_registry()))).parameters
    if any(item.kind is Parameter.VAR_KEYWORD for item in built.values()):
        return
    declared = {
        name: Parameter.empty if field.is_required() else field.default
        for name, field in spec.arguments.model_fields.items()
    }

    assert {n: p.default for n, p in built.items() if n != "ctx"} == declared


async def rest_and_tool(gold: Gold, filters: dict[str, str]) -> tuple[Reply, Any, int]:
    roomy = await gold.stack.plan(requests_per_second=100, burst=100)
    issued = await gold.stack.key(roomy)
    path = f"/v1/datasets/awards?{urlencode(filters)}"
    rest = await call(gold.stack.app, path, key=issued.key)
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(
            query_dataset.NAME, {"name": "awards", "filters": filters}
        )
    return rest, reply, await gold.stack.meter.month_records(issued.account_id)


@pytest.mark.parametrize(
    ("stored", "filters"),
    [
        (SUPPLIER, {"supplier_cnpj": PUNCTUATED}),
        (SUPPLIER, {"supplier_cnpj": f" {PUNCTUATED} "}),
        (ALPHANUMERIC, {"supplier_cnpj": "12.abc.345/01de-35"}),
        (
            SUPPLIER,
            {"supplier_cnpj__gte": "11.222.333", "supplier_cnpj__lte": "11222333"},
        ),
        (ALPHANUMERIC, {"supplier_cnpj__gte": "12.abc.345"}),
        (WRONG_DIGITS, {"supplier_cnpj": WRONG_DIGITS}),
    ],
)
async def test_a_punctuated_cnpj_finds_the_rows(
    gold: Gold, stored: str, filters: dict[str, str]
) -> None:
    await gold.insert_awards(CNPJ_ROWS, datetime.now(UTC), Batch(supplier=stored))

    rest, reply, _ = await rest_and_tool(gold, filters)

    assert rest.status == HTTPStatus.OK
    assert [row["supplier_cnpj"] for row in rest.json()["data"]] == [stored] * CNPJ_ROWS
    assert reply.structured_content == rest.json()


@pytest.mark.parametrize(
    "filters",
    [
        {"supplier_cnpj": "191"},
        {"supplier_cnpj": "11222333"},
        {"supplier_cnpj": "112223330001AB"},
        {"supplier_cnpj": "not a CNPJ"},
        {"buyer_cnpj": ""},
        {"supplier_cnpj__gte": "./-"},
        {"supplier_cnpj__gte": "null"},
        {"supplier_cnpj__lte": "undefined"},
        {"supplier_cnpj__lte": "112223330001811"},
    ],
)
async def test_a_malformed_cnpj_is_a_422(gold: Gold, filters: dict[str, str]) -> None:
    await gold.insert_awards(CNPJ_ROWS, datetime.now(UTC))

    rest, reply, charged = await rest_and_tool(gold, filters)

    assert rest.status == HTTPStatus.UNPROCESSABLE_ENTITY
    detail = rest.json()["detail"]
    assert "punctuation allowed" in detail
    assert "check digit" not in detail
    assert reply.is_error is True
    assert detail in tool_text(reply)
    assert charged == 0
