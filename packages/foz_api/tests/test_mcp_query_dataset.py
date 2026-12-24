"""``query_dataset`` against ``GET /v1/datasets/{name}`` over the same app."""

from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Any
from urllib.parse import urlencode

import httpx2
import pytest
from api_testing import Reply, call
from api_testing.gold import TODAY, Batch, Gold, make_gold, no_lake
from api_testing.stack import RECORDS_ROUTE, Stack
from fastapi import FastAPI
from foz_api.core.cold import ColdPage, ColdReader
from foz_api.core.errors import ApiError, Problem
from foz_api.core.query import Condition, SyncWindow
from foz_api.http.app import MCP_PATH
from foz_api.mcp.server import app_catalog, app_column_types, install_mcp
from foz_api.mcp.tools.query_dataset import (
    DEFAULT_LIMIT,
    DESCRIPTION,
    MAX_LIMIT,
    NAME,
)
from foz_common.clock import zone_of
from foz_datasets.registry import DatasetRegistry, DatasetSpec, load_registry
from mcp import Client
from mcp.client.streamable_http import streamable_http_client
from mcp.types import TextContent

pytestmark = pytest.mark.anyio

BASE = "http://testserver"
ZONE = zone_of("America/Sao_Paulo")
RECENT = datetime(2026, 11, 1, tzinfo=UTC)
OLD = datetime(2024, 5, 1, tzinfo=UTC)
ROWS = 5
PAGE = 2
QUOTA = 10
QUOTA_LEFT = 3
ZEROS = "00000000000191"
PUNCTUATED = "11.222.333/0001-81"


@dataclass
class FailingCold(ColdReader):
    """A cold reader whose every query fails with ``error``."""

    error: ApiError | None = None

    async def sync_page(
        self,
        spec: DatasetSpec,
        window: SyncWindow,
        conditions: Sequence[Condition] = (),
        *,
        include_deleted: bool = False,
    ) -> ColdPage:
        del spec, window, conditions, include_deleted
        assert self.error is not None
        raise self.error


async def drop_state(stack: Stack) -> None:
    await stack.pool.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_history_state")
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_publish_batches")


async def record_watermark(stack: Stack) -> None:
    await stack.pool.execute(
        "CREATE TABLE gold._foz_history_state "
        "(dataset text PRIMARY KEY, complete_through timestamptz)"
    )
    await stack.pool.execute(
        "INSERT INTO gold._foz_history_state VALUES ('awards', $1)", TODAY
    )


async def serve(
    stack: Stack,
    cold: ColdReader | None = None,
    registry: DatasetRegistry | None = None,
) -> Gold:
    made = await make_gold(stack, cold=cold, registry=registry)
    install_mcp(
        stack.app,
        app_catalog(stack.app, made.registry),
        made.registry,
        app_column_types(stack.app),
        ZONE,
    )
    return made


@pytest.fixture(name="stack")
async def stack_without_state(stack: Stack) -> AsyncGenerator[Stack]:
    await drop_state(stack)
    yield stack
    await drop_state(stack)


@pytest.fixture
async def gold(stack: Stack) -> AsyncGenerator[Gold]:
    made = await serve(stack)
    async with stack.app.router.lifespan_context(stack.app):
        yield made


async def roomy_key(gold: Gold) -> str:
    plan = await gold.stack.plan(requests_per_second=100, burst=100)
    return (await gold.stack.key(plan)).key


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


async def ask(app: FastAPI, key: str, **arguments: Any) -> Any:
    async with connect(app, key) as client:
        return await client.call_tool(NAME, {"name": "awards", **arguments})


async def rest(app: FastAPI, key: str, **query: Any) -> Reply:
    return await call(app, f"/v1/datasets/awards?{urlencode(query)}", key=key)


def answer(reply: Any) -> dict[str, Any]:
    assert reply.is_error is False, reply.content
    found: dict[str, Any] = reply.structured_content
    return found


def refusal(reply: Any) -> str:
    assert reply.is_error is True
    block = reply.content[0]
    assert isinstance(block, TextContent)
    assert "Traceback" not in block.text
    return block.text


def keys_of(document: dict[str, Any]) -> list[str]:
    return [row["procurement_id"] for row in document["data"]]


async def test_a_recent_read_equals_the_rest_answer(gold: Gold) -> None:
    keys = await gold.insert_awards(ROWS, RECENT)
    key = await roomy_key(gold)

    found = answer(await ask(gold.stack.app, key))

    assert found == (await rest(gold.stack.app, key)).json()
    assert keys_of(found) == keys
    assert found["coverage"]["scope"] == "recent"
    assert found["coverage"]["partial"] is True
    assert "internal_note" not in found["data"][0]


@pytest.mark.parametrize(
    ("arguments", "query"),
    [
        (
            {"filters": {"uf": "SP", "awarded_at__gte": "2026-01-01"}},
            {"uf": "SP", "awarded_at__gte": "2026-01-01"},
        ),
        (
            {"updated_since": "2026-11-01T00:00:00.000002"},
            {"updated_since": "2026-11-01T00:00:00.000002"},
        ),
        ({"limit": PAGE}, {"limit": PAGE}),
        ({"filters": {"uf": "RJ"}}, {"uf": "RJ"}),
    ],
)
async def test_parameters_mean_what_they_mean_in_rest(
    gold: Gold, arguments: dict[str, Any], query: dict[str, Any]
) -> None:
    await gold.insert_awards(ROWS, RECENT)
    key = await roomy_key(gold)

    found = answer(await ask(gold.stack.app, key, **arguments))

    assert found == (await rest(gold.stack.app, key, **query)).json()


@pytest.mark.parametrize("value", [191, 1.5, True])
@pytest.mark.parametrize("name", ["supplier_cnpj", "uf__gte"])
async def test_a_text_column_takes_only_a_string(
    gold: Gold, name: str, value: float
) -> None:
    await gold.insert_awards(ROWS, RECENT)
    issued = await gold.stack.key()

    text = refusal(await ask(gold.stack.app, issued.key, filters={name: value}))

    assert f"Filter {name} is text: send its value as a string" in text
    assert "14 characters" in text
    assert await gold.stack.meter.month_records(issued.account_id) == 0


async def test_a_cnpj_string_keeps_its_leading_zeros(gold: Gold) -> None:
    await gold.insert_awards(ROWS, RECENT, Batch(supplier=ZEROS))
    key = await roomy_key(gold)

    found = answer(await ask(gold.stack.app, key, filters={"supplier_cnpj": ZEROS}))

    assert found == (await rest(gold.stack.app, key, supplier_cnpj=ZEROS)).json()
    assert len(found["data"]) == ROWS


async def test_a_punctuated_cnpj_finds_the_rows_like_rest(gold: Gold) -> None:
    await gold.insert_awards(ROWS, RECENT)
    key = await roomy_key(gold)
    filters = {"supplier_cnpj": PUNCTUATED}

    found = answer(await ask(gold.stack.app, key, filters=filters))

    assert found == (await rest(gold.stack.app, key, **filters)).json()
    assert len(found["data"]) == ROWS


@pytest.mark.parametrize(
    ("column", "value", "text", "setup"),
    [
        ("item_no", 1, "1", "UPDATE gold.awards SET item_no = 1"),
        ("total_value", 10.5, "10.5", "UPDATE gold.awards SET total_value = 10.5"),
        (
            "active",
            True,
            "true",
            "ALTER TABLE gold.awards ALTER active TYPE boolean USING true",
        ),
    ],
)
async def test_a_typed_column_takes_its_json_value(
    stack: Stack, column: str, value: float, text: str, setup: str
) -> None:
    registry = load_registry()
    awards = registry.get("awards")
    fields = tuple(dict.fromkeys((*awards.fields, column)))
    filters = (*awards.filters, column)
    spec = awards.model_copy(update={"fields": fields, "filters": filters})
    others = [item for item in registry if item.name != spec.name]
    made = await serve(stack, registry=DatasetRegistry([*others, spec]))
    await made.insert_awards(ROWS, RECENT)
    await stack.pool.execute(setup)
    key = await roomy_key(made)

    async with stack.app.router.lifespan_context(stack.app):
        found = answer(await ask(stack.app, key, filters={column: value}))

    assert found == (await rest(stack.app, key, **{column: text})).json()
    assert len(found["data"]) == ROWS


@pytest.mark.parametrize("name", ["uf", "updated_Since", "ctx"])
async def test_an_unknown_argument_is_refused_and_free(gold: Gold, name: str) -> None:
    await gold.insert_awards(ROWS, RECENT)
    issued = await gold.stack.key()

    text = refusal(await ask(gold.stack.app, issued.key, **{name: "SP"}))

    assert f"Unknown argument '{name}'" in text
    assert "inside `filters`" in text
    assert await gold.stack.meter.month_records(issued.account_id) == 0


async def test_the_input_schema_takes_no_other_arguments(gold: Gold) -> None:
    issued = await gold.stack.key()
    async with connect(gold.stack.app, issued.key) as client:
        listed = await client.list_tools()

    schema = next(tool for tool in listed.tools if tool.name == NAME).input_schema

    assert schema["additionalProperties"] is False
    assert schema["required"] == ["name"]
    assert set(schema["properties"]) == {
        "name",
        "filters",
        "limit",
        "cursor",
        "updated_since",
        "history",
    }


async def test_a_full_read_equals_the_rest_answer(gold: Gold) -> None:
    await gold.insert_awards(ROWS, OLD)
    issued = await gold.stack.key("pro")

    found = answer(await ask(gold.stack.app, issued.key, history=True))

    assert found == (await rest(gold.stack.app, issued.key, history="true")).json()
    assert found["coverage"]["scope"] == "full"
    assert found["coverage"]["partial"] is False
    assert len(found["data"]) == ROWS


@pytest.mark.parametrize(
    ("arguments", "query"),
    [
        ({"history": True}, {"history": "true"}),
        (
            {"filters": {"awarded_at__gte": "2024-01-01"}},
            {"awarded_at__gte": "2024-01-01"},
        ),
    ],
)
async def test_the_free_plan_is_refused_history(
    gold: Gold, arguments: dict[str, Any], query: dict[str, Any]
) -> None:
    await gold.insert_awards(ROWS, RECENT)
    issued = await gold.stack.key("free")
    blocked = await rest(gold.stack.app, issued.key, **query)
    assert blocked.status == HTTPStatus.FORBIDDEN

    reply = await ask(gold.stack.app, issued.key, **arguments)

    assert blocked.json()["detail"] in refusal(reply)
    assert await gold.stack.meter.month_records(issued.account_id) == 0


@pytest.mark.parametrize(
    ("arguments", "query"),
    [
        ({"filters": {"internal_note": "x"}}, {"internal_note": "x"}),
        ({"filters": {"awarded_at__gte": "soon"}}, {"awarded_at__gte": "soon"}),
        ({"cursor": "nonsense"}, {"cursor": "nonsense"}),
    ],
)
async def test_a_bad_request_gets_the_rest_message(
    gold: Gold, arguments: dict[str, Any], query: dict[str, Any]
) -> None:
    issued = await gold.stack.key()
    blocked = await rest(gold.stack.app, issued.key, **query)

    reply = await ask(gold.stack.app, issued.key, **arguments)

    assert blocked.json()["detail"] in refusal(reply)
    assert await gold.stack.meter.month_records(issued.account_id) == 0


@pytest.mark.parametrize("name", ["limit", "history", "cursor", "updated_since"])
async def test_a_parameter_is_not_taken_from_the_filters(gold: Gold, name: str) -> None:
    issued = await gold.stack.key()

    reply = await ask(gold.stack.app, issued.key, filters={name: "1"})

    assert f"Unknown parameter '{name}'" in refusal(reply)


async def test_an_unknown_dataset_names_the_datasets(gold: Gold) -> None:
    issued = await gold.stack.key()

    text = refusal(await ask(gold.stack.app, issued.key, name="no_such"))

    assert "Not Found" in text
    for name in gold.registry.names():
        assert name in text


@pytest.mark.parametrize("limit", [0, MAX_LIMIT + 1])
async def test_the_limit_is_capped(gold: Gold, limit: int) -> None:
    issued = await gold.stack.key()

    reply = await ask(gold.stack.app, issued.key, limit=limit)

    assert f"limit must be between 1 and {MAX_LIMIT}" in refusal(reply)


async def test_a_call_without_a_limit_returns_the_default(gold: Gold) -> None:
    await gold.insert_awards(MAX_LIMIT + 1, RECENT)
    key = await roomy_key(gold)

    found = answer(await ask(gold.stack.app, key))
    most = answer(await ask(gold.stack.app, key, limit=MAX_LIMIT))

    assert len(found["data"]) == DEFAULT_LIMIT
    assert len(most["data"]) == MAX_LIMIT


async def test_a_walk_with_the_cursor_returns_every_row_once(gold: Gold) -> None:
    keys = await gold.insert_awards(ROWS, RECENT)
    key = await roomy_key(gold)
    seen: list[str] = []
    cursor: str | None = None
    more = True

    while more:
        found = answer(await ask(gold.stack.app, key, limit=PAGE, cursor=cursor))
        seen += keys_of(found)
        cursor, more = found["next_cursor"], found["has_more"]

    assert seen == keys


@pytest.mark.parametrize("history", [False, True])
async def test_a_cursor_works_on_both(gold: Gold, history: bool) -> None:
    await gold.insert_awards(ROWS, RECENT)
    issued = await gold.stack.key("pro")
    app, key = gold.stack.app, issued.key
    start: dict[str, Any] = {"history": "true"} if history else {}
    first = answer(await ask(app, key, limit=PAGE, history=history))
    from_rest = (await rest(app, key, limit=PAGE, **start)).json()["next_cursor"]

    by_rest = (await rest(app, key, limit=PAGE, cursor=first["next_cursor"])).json()
    by_tool = answer(await ask(app, key, limit=PAGE, cursor=from_rest))

    assert first["next_cursor"] == from_rest
    assert by_tool == by_rest
    assert by_tool["coverage"]["scope"] == ("full" if history else "recent")


async def test_a_spent_quota_gets_the_rest_402_message(gold: Gold) -> None:
    await gold.insert_awards(ROWS, RECENT)
    plan = await gold.stack.plan(100, 100, records=QUOTA)
    issued = await gold.stack.key(plan)
    await gold.stack.meter.add(issued.account_id, QUOTA)
    blocked = await call(gold.stack.app, f"{RECORDS_ROUTE}?n=1", key=issued.key)
    assert blocked.status == HTTPStatus.PAYMENT_REQUIRED

    reply = await ask(gold.stack.app, issued.key)

    assert blocked.json()["detail"] in refusal(reply)
    assert await gold.stack.meter.month_records(issued.account_id) == QUOTA


async def test_the_quota_cuts_the_page(gold: Gold) -> None:
    keys = await gold.insert_awards(ROWS, RECENT)
    plan = await gold.stack.plan(100, 100, records=QUOTA)
    issued = await gold.stack.key(plan)
    await gold.stack.meter.add(issued.account_id, QUOTA - QUOTA_LEFT)

    found = answer(await ask(gold.stack.app, issued.key))

    assert keys_of(found) == keys[:QUOTA_LEFT]
    assert found["has_more"] is True
    assert found["next_cursor"]
    assert await gold.stack.meter.month_records(issued.account_id) == QUOTA


async def test_the_rows_returned_are_charged(gold: Gold) -> None:
    await gold.insert_awards(ROWS, RECENT)
    issued = await gold.stack.key()

    answer(await ask(gold.stack.app, issued.key, limit=PAGE))

    assert await gold.stack.meter.month_records(issued.account_id) == PAGE


@pytest.mark.parametrize(
    ("status", "slug", "detail"),
    [
        (503, "history-unavailable", "The history of awards is not available now."),
        (504, "history-timeout", "The history query of awards took too long."),
    ],
)
async def test_a_cold_failure_charges_nothing(
    stack: Stack, status: int, slug: str, detail: str
) -> None:
    error = ApiError(Problem(status, slug, detail))
    gold = await serve(stack, FailingCold(no_lake(), error=error))
    issued = await stack.key("pro")
    await record_watermark(stack)

    async with stack.app.router.lifespan_context(stack.app):
        reply = await ask(gold.stack.app, issued.key, history=True)

    assert detail in refusal(reply)
    assert await stack.meter.month_records(issued.account_id) == 0


def test_the_description_tells_how_to_read_on_and_what_is_partial() -> None:
    for wanted in [
        "coverage.partial",
        "next_cursor",
        "history=true",
        "plan with history",
        f"at most {MAX_LIMIT} rows",
    ]:
        assert wanted in DESCRIPTION
