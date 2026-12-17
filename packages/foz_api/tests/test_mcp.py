"""Tests of the MCP server at ``/mcp``: the SDK client in process, over HTTP."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Any

import httpx2
import pytest
from api_testing import call, post_json
from api_testing.gold import Gold, make_gold
from api_testing.stack import RECORDS_ROUTE, Stack
from fastapi import FastAPI
from foz_api.core.catalog import Catalog, CatalogDataset, JsonType
from foz_api.core.query import DEFAULT_LIMIT
from foz_api.http.app import MCP_PATH
from foz_api.http.routes.catalog import install_catalog_routes
from foz_api.http.routes.exports import install_export_routes
from foz_api.mcp.server import app_catalog, install_mcp
from foz_api.mcp.tools import TOOLS, describe_dataset
from foz_api.mcp.tools.describe_dataset import example_value
from foz_api.mcp.tools.search_catalog import NAME, search
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import TextContent

pytestmark = pytest.mark.anyio

BASE = "http://testserver"
LIST_TOOLS = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
BAD_KEY = "lume_test_" + "x" * 40


@pytest.fixture
async def gold(stack: Stack) -> AsyncGenerator[Gold]:
    made = await make_gold(stack)
    install_catalog_routes(stack.app, made.registry)
    install_export_routes(stack.app, made.registry)
    install_mcp(stack.app, app_catalog(stack.app, made.registry), made.registry)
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


def test_search_with_an_empty_query_keeps_every_dataset() -> None:
    catalog = Catalog(
        data=[
            CatalogDataset(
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
            for name in ("one", "two")
        ]
    )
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
    first = spec.filters[0]
    query = found["example"]["query_dataset"]
    assert query["name"] == "awards"
    assert list(query["filters"]) == [first]
    assert query["limit"] == DEFAULT_LIMIT
    assert (
        found["example"]["rest_path"]
        == f"/v1/datasets/awards?{first}={query['filters'][first]}"
    )


async def test_describe_dataset_without_a_hot_window_is_null(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(describe_dataset.NAME, {"name": "company"})
    assert reply.is_error is False
    found = reply.structured_content
    assert found is not None
    assert found["hot_window"] is None


async def test_describe_dataset_example_is_a_working_rest_path(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(describe_dataset.NAME, {"name": "contracts"})
    found = reply.structured_content
    assert found is not None
    rest = await call(gold.stack.app, found["example"]["rest_path"], key=issued.key)
    assert rest.status == HTTPStatus.OK


async def test_describe_dataset_unknown_name_lists_the_valid_names(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        reply = await client.call_tool(describe_dataset.NAME, {"name": "no_such"})
    assert reply.is_error is True
    block = reply.content[0]
    assert isinstance(block, TextContent)
    text = block.text
    assert "no_such" in text
    for name in gold.registry.names():
        assert name in text


@pytest.mark.parametrize(
    ("column", "json_type", "expected"),
    [
        ("cnpj", "string", "example"),
        ("awarded_at", "string", "2026-01-01"),
        ("estimated_value", "number", "1"),
        ("modality_id", "integer", "1"),
        ("is_headquarters", "boolean", "true"),
    ],
)
def test_example_value_follows_the_column_type(
    column: str, json_type: JsonType, expected: str
) -> None:
    assert example_value(column, json_type) == expected
