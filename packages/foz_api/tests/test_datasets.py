"""Acceptance tests of T14 over HTTP: dataset sync, filters, plans, metering."""

import asyncio
import json
from datetime import UTC, date, datetime, timedelta
from http import HTTPStatus
from typing import Any

import asyncpg
import pytest
from api_testing import Reply, call, streamed
from api_testing.gold import (
    BUYER,
    SUPPLIER,
    WINDOW_START,
    Batch,
    Gold,
    make_gold,
)
from api_testing.stack import Stack
from fastapi import FastAPI
from foz_api.core.query import NDJSON_TYPE
from foz_api.core.routing import HELD_IDLE_SECONDS, HeldPages
from foz_api.http.openapi import filter_parameters, route_responses
from foz_api.http.routes import datasets
from foz_api.http.routes.companies import install_company_routes
from foz_datasets.registry import DatasetRegistry, load_registry

pytestmark = pytest.mark.anyio

NDJSON = [("accept", NDJSON_TYPE)]
PAGE = 17
LONG_AGO = datetime(2026, 1, 1, tzinfo=UTC)
SMALL = 20
PAIR = 2
BIG = 2500
BIG_PAGE = 2400
TAIL = BIG - BIG_PAGE
MIN_CHUNKS = 4
FIRST_PAGE = 7
SECOND_PAGE = 11
LOOKUP_PAGE = 5
QUOTA = 100
QUOTA_LEFT = 5
FIVE = 5
FOUND_AWARDS = 3
FOUND_VALUE = 1234.5
OPEN_ENDED = {"contracts": "contract_id", "sanctions": "sanction_id"}
INSERT_OPEN_ENDED = {
    "contracts": "INSERT INTO gold.contracts (contract_id, ends_at, source_name, "
    "source_record_id, run_id) VALUES ($1, $2, 'pncp', $1, 'r')",
    "sanctions": "INSERT INTO gold.sanctions (sanction_id, ends_at, source_name, "
    "source_record_id, run_id) VALUES ($1, $2, 'cgu_sanctions', $1, 'r')",
}
INSIDE = "2026-03-01"
BEFORE = "2024-03-01"
STALL_LIMIT = 0.5
STREAMS = 2
CHUNK_BYTES = 64 * 1024
THIRD = 3


@pytest.fixture
async def gold(stack: Stack) -> Gold:
    return await make_gold(stack)


async def page(gold: Gold, key: str, cursor: str | None, size: int = PAGE) -> Any:
    query = f"/v1/datasets/awards?limit={size}"
    if cursor:
        query += f"&cursor={cursor}"
    reply = await call(gold.stack.app, query, key=key)
    assert reply.status == HTTPStatus.OK, reply.body
    return reply.json()


async def drain(
    gold: Gold, key: str, cursor: str | None = None
) -> tuple[list[Any], str | None]:
    rows: list[Any] = []
    while True:
        body = await page(gold, key, cursor)
        rows += body["data"]
        cursor = body["next_cursor"]
        if not body["has_more"]:
            return rows, cursor


async def test_walk_returns_every_row_exactly_once_despite_inserts(
    stack: Stack,
) -> None:
    gold = await make_gold(stack, lag=60)
    issued = await stack.key()
    expected = await gold.insert_awards(120, LONG_AGO, Batch(group=10))
    first = await page(gold, issued.key, None)
    seen = [row["procurement_id"] for row in first["data"]]
    cursor = first["next_cursor"]
    now = datetime.now(UTC)
    new = await gold.insert_awards(10, updated_at=now, batch=Batch(start=1000))
    late = await gold.insert_awards(5, now - timedelta(seconds=30), Batch(start=2000))
    while True:
        body = await page(gold, issued.key, cursor)
        seen += [row["procurement_id"] for row in body["data"]]
        cursor = body["next_cursor"]
        if not body["has_more"]:
            break
    assert seen == expected
    gold.access.sync_lag_seconds = 0
    rest, cursor = await drain(gold, issued.key, cursor)
    seen += [row["procurement_id"] for row in rest]
    assert sorted(seen) == sorted(expected + new + late)
    assert len(seen) == len(set(seen))
    assert await drain(gold, issued.key, cursor) == ([], cursor)


async def test_a_late_commit_older_than_the_cursor_is_missed_without_lag(
    stack: Stack,
) -> None:
    gold = await make_gold(stack, lag=0)
    issued = await stack.key()
    await gold.insert_awards(SMALL, updated_at=LONG_AGO)
    rows, cursor = await drain(gold, issued.key)
    assert len(rows) == SMALL
    await gold.insert_awards(3, LONG_AGO - timedelta(hours=1), Batch(start=500))
    assert await drain(gold, issued.key, cursor) == ([], cursor)


async def test_updates_and_soft_deletes_come_back_with_their_new_position(
    stack: Stack,
) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(3, updated_at=LONG_AGO)
    rows, cursor = await drain(gold, issued.key)
    assert [row["deleted_at"] for row in rows] == [None, None, None]
    await stack.pool.execute(
        "UPDATE gold.awards SET deleted_at = now(), updated_at = now() "
        "WHERE procurement_id = 'p000001'"
    )
    changed, cursor = await drain(gold, issued.key, cursor)
    assert [row["procurement_id"] for row in changed] == ["p000001"]
    assert changed[0]["deleted_at"] is not None
    assert changed[0]["supplier_cnpj"] == SUPPLIER
    assert (await drain(gold, issued.key, cursor))[0] == []


async def test_cursor_is_opaque_and_bad_ones_are_400(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(2, updated_at=LONG_AGO)
    body = await page(gold, issued.key, None, 1)
    assert "|" not in body["next_cursor"]
    assert body["has_more"] is True
    for bad in ["x", "bm90LWEtY3Vyc29y", "MjAyNi0wMS0wMXwx"]:
        reply = await call(
            stack.app, f"/v1/datasets/awards?cursor={bad}", key=issued.key
        )
        assert reply.status == HTTPStatus.BAD_REQUEST
        assert reply.json()["type"].endswith("invalid-cursor")


async def test_fields_outside_the_registry_never_leave(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(1, updated_at=LONG_AGO)
    spec = gold.registry.get("awards")
    expected = {*spec.fields, "updated_at", "row_id", "deleted_at"}
    json_reply = await call(stack.app, "/v1/datasets/awards", key=issued.key)
    assert set(json_reply.json()["data"][0]) == expected
    nd = await call(stack.app, "/v1/datasets/awards", key=issued.key, headers=NDJSON)
    assert set(json.loads(nd.body.splitlines()[0])) == expected
    assert b"secret" not in json_reply.body + nd.body
    company = await call(stack.app, f"/v1/companies/{SUPPLIER}/awards", key=issued.key)
    assert set(company.json()["data"][0]) == set(spec.fields)


async def test_filters_are_the_registered_ones_and_typed(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(3, updated_at=LONG_AGO)
    await gold.insert_awards(2, LONG_AGO, Batch(start=10, supplier=BUYER))
    path = "/v1/datasets/awards"
    by_supplier = await call(stack.app, f"{path}?supplier_cnpj={BUYER}", key=issued.key)
    assert len(by_supplier.json()["data"]) == PAIR
    bounded = await call(
        stack.app,
        f"{path}?awarded_at__gte=2026-01-01T00:00:00Z&uf=SP&limit=1",
        key=issued.key,
    )
    assert bounded.status == HTTPStatus.OK
    for query in [
        "description=x",
        "internal_note=secret",
        "uf=SP&uf=RJ",
        "awarded_at=not-a-date",
        "limit=0",
        "limit=1001",
        "updated_since=yesterday",
    ]:
        reply = await call(stack.app, f"{path}?{query}", key=issued.key)
        assert reply.status == HTTPStatus.UNPROCESSABLE_ENTITY, query
        assert reply.json()["type"].endswith("invalid-request")


async def test_ndjson_streams_in_batches_with_a_meta_line(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key(plan="scale")
    await gold.insert_awards(BIG, updated_at=LONG_AGO)
    reply = await call(
        stack.app,
        f"/v1/datasets/awards?limit={BIG_PAGE}",
        key=issued.key,
        headers=NDJSON,
    )
    assert reply.status == HTTPStatus.OK
    assert reply.headers["content-type"].startswith(NDJSON_TYPE)
    lines = [json.loads(line) for line in reply.body.splitlines()]
    meta = lines.pop()["_meta"]
    assert len(lines) == BIG_PAGE
    assert meta["records"] == BIG_PAGE
    assert meta["coverage"]["scope"] == "recent"
    assert meta["has_more"] is True
    assert reply.chunks >= MIN_CHUNKS
    rest = await call(
        stack.app,
        f"/v1/datasets/awards?limit={BIG_PAGE}&cursor={meta['next_cursor']}",
        key=issued.key,
        headers=NDJSON,
    )
    tail = [json.loads(line) for line in rest.body.splitlines()]
    assert len(tail) - 1 == TAIL
    assert tail[-1]["_meta"]["has_more"] is False
    assert {r["row_id"] for r in lines}.isdisjoint(r["row_id"] for r in tail[:-1])
    assert reply.headers.get("ratelimit-limit")


async def test_ndjson_allows_more_rows_than_json(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(1, updated_at=LONG_AGO)
    url = "/v1/datasets/awards?limit=50000"
    assert (
        await call(stack.app, url, key=issued.key)
    ).status == HTTPStatus.UNPROCESSABLE_ENTITY
    ok = await call(stack.app, url, key=issued.key, headers=NDJSON)
    assert ok.status == HTTPStatus.OK


async def test_usage_is_the_rows_returned(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(30, updated_at=LONG_AGO)
    await call(stack.app, f"/v1/datasets/awards?limit={FIRST_PAGE}", key=issued.key)
    assert await stack.meter.month_records(issued.account_id) == FIRST_PAGE
    await call(
        stack.app,
        f"/v1/datasets/awards?limit={SECOND_PAGE}",
        key=issued.key,
        headers=NDJSON,
    )
    assert (
        await stack.meter.month_records(issued.account_id) == FIRST_PAGE + SECOND_PAGE
    )
    await call(
        stack.app,
        f"/v1/companies/{SUPPLIER}/awards?limit={LOOKUP_PAGE}",
        key=issued.key,
    )
    assert (
        await stack.meter.month_records(issued.account_id)
        == FIRST_PAGE + SECOND_PAGE + LOOKUP_PAGE
    )


async def test_min_plan_above_the_account_plan_is_403(stack: Stack) -> None:
    spec = load_registry().get("awards")
    strict = DatasetRegistry([spec.model_copy(update={"min_plan": "pro"})])
    await make_gold(stack, registry=strict)
    free = await stack.key("free")
    pro = await stack.key("pro")
    denied = await call(stack.app, "/v1/datasets/awards", key=free.key)
    assert denied.status == HTTPStatus.FORBIDDEN
    assert denied.json()["min_plan"] == "pro"
    assert (
        await call(stack.app, "/v1/datasets/awards", key=pro.key)
    ).status == HTTPStatus.OK


async def test_company_routes_find_rows_by_any_cnpj_column(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(PAIR, updated_at=LONG_AGO)
    by_buyer = await call(stack.app, f"/v1/companies/{BUYER}/awards", key=issued.key)
    by_supplier = await call(
        stack.app, f"/v1/companies/{SUPPLIER}/awards", key=issued.key
    )
    assert len(by_buyer.json()["data"]) == PAIR
    assert len(by_supplier.json()["data"]) == PAIR
    masked = await call(
        stack.app, "/v1/companies/11.222.333.000181/awards", key=issued.key
    )
    assert masked.status == HTTPStatus.OK
    bad = await call(stack.app, "/v1/companies/123/awards", key=issued.key)
    assert bad.status == HTTPStatus.UNPROCESSABLE_ENTITY
    assert bad.json()["type"].endswith("invalid-cnpj")
    assert (
        await call(stack.app, f"/v1/companies/{SUPPLIER}/company", key=issued.key)
    ).status == HTTPStatus.NOT_FOUND


async def test_lookups_hide_soft_deleted_rows_and_flag_more(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(3, updated_at=LONG_AGO)
    await stack.pool.execute(
        "UPDATE gold.awards SET deleted_at = now() WHERE procurement_id = 'p000000'"
    )
    url = f"/v1/companies/{SUPPLIER}/awards"
    body = (await call(stack.app, url, key=issued.key)).json()
    assert [r["procurement_id"] for r in body["data"]] == ["p000001", "p000002"]
    assert body["has_more"] is False
    short = (await call(stack.app, f"{url}?limit=1", key=issued.key)).json()
    assert short["has_more"] is True


async def test_company_hub_returns_one_company_with_an_etag(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await stack.pool.execute(
        "INSERT INTO gold.company (cnpj, legal_name, uf, source_name, "
        "source_record_id, run_id) VALUES ($1, 'ACME', 'SP', 'receita_cnpj', '1', 'r')",
        SUPPLIER,
    )
    url = f"/v1/companies/{SUPPLIER}"
    first = await call(stack.app, url, key=issued.key)
    assert first.status == HTTPStatus.OK
    assert first.json()["legal_name"] == "ACME"
    etag = first.headers["etag"]
    before = await stack.meter.month_records(issued.account_id)
    again = await call(
        stack.app, url, key=issued.key, headers=[("if-none-match", etag)]
    )
    assert again.status == HTTPStatus.NOT_MODIFIED
    assert again.body == b""
    assert await stack.meter.month_records(issued.account_id) == before
    missing = await call(stack.app, f"/v1/companies/{BUYER}", key=issued.key)
    assert missing.status == HTTPStatus.NOT_FOUND
    assert gold.registry.get("company")


async def create_totals(stack: Stack) -> None:
    await stack.pool.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await stack.pool.execute("DROP TABLE IF EXISTS gold.supplier_totals")
    await stack.pool.execute(
        "CREATE TABLE gold.supplier_totals (supplier_cnpj text, award_count integer, "
        "awarded_value numeric, first_awarded_at timestamptz, "
        "last_awarded_at timestamptz, contract_count integer, "
        "contracted_value numeric, first_signed_at timestamptz, "
        "last_signed_at timestamptz, source_name text, source_record_id text, "
        "run_id text, internal_note text DEFAULT 'secret', "
        "row_id bigint GENERATED ALWAYS AS IDENTITY, "
        "updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz)"
    )
    await stack.pool.execute(
        "INSERT INTO gold.supplier_totals (supplier_cnpj, award_count, awarded_value, "
        "contract_count, contracted_value, source_name, source_record_id, run_id) "
        "VALUES ($1, 3, 1234.50, 0, NULL, 'pncp', $1, 'run')",
        SUPPLIER,
    )


async def test_company_totals_returns_the_all_time_totals_of_a_supplier(
    stack: Stack,
) -> None:
    await make_gold(stack)
    await create_totals(stack)
    issued = await stack.key()
    url = f"/v1/companies/{SUPPLIER}/totals"
    first = await call(stack.app, url, key=issued.key)
    assert first.status == HTTPStatus.OK
    body = first.json()
    assert body["supplier_cnpj"] == SUPPLIER
    assert body["award_count"] == FOUND_AWARDS
    assert float(body["awarded_value"]) == FOUND_VALUE
    assert body["contract_count"] == 0
    assert "internal_note" not in body
    assert "deleted_at" not in body
    masked = await call(
        stack.app, "/v1/companies/11.222.333.000181/totals", key=issued.key
    )
    assert masked.status == HTTPStatus.OK
    before = await stack.meter.month_records(issued.account_id)
    again = await call(
        stack.app,
        url,
        key=issued.key,
        headers=[("if-none-match", first.headers["etag"])],
    )
    assert again.status == HTTPStatus.NOT_MODIFIED
    assert await stack.meter.month_records(issued.account_id) == before


async def test_company_totals_answers_404_for_an_unknown_cnpj(stack: Stack) -> None:
    await make_gold(stack)
    await create_totals(stack)
    issued = await stack.key()
    missing = await call(stack.app, f"/v1/companies/{BUYER}/totals", key=issued.key)
    assert missing.status == HTTPStatus.NOT_FOUND
    assert missing.json()["type"].endswith("not-found")
    await stack.pool.execute("UPDATE gold.supplier_totals SET deleted_at = now()")
    hidden = await call(stack.app, f"/v1/companies/{SUPPLIER}/totals", key=issued.key)
    assert hidden.status == HTTPStatus.NOT_FOUND


async def test_company_totals_rejects_a_bad_cnpj_a_query_and_a_missing_key(
    stack: Stack,
) -> None:
    await make_gold(stack)
    await create_totals(stack)
    issued = await stack.key()
    bad = await call(stack.app, "/v1/companies/123/totals", key=issued.key)
    assert bad.status == HTTPStatus.UNPROCESSABLE_ENTITY
    assert bad.json()["type"].endswith("invalid-cnpj")
    query = await call(
        stack.app, f"/v1/companies/{SUPPLIER}/totals?uf=SP", key=issued.key
    )
    assert query.status == HTTPStatus.UNPROCESSABLE_ENTITY
    anonymous = await call(stack.app, f"/v1/companies/{SUPPLIER}/totals")
    assert anonymous.status == HTTPStatus.UNAUTHORIZED


async def test_errors_are_problems_with_rate_headers(stack: Stack) -> None:
    await make_gold(stack)
    reply: Reply = await call(stack.app, "/v1/datasets/awards")
    assert reply.status == HTTPStatus.UNAUTHORIZED
    assert reply.headers["content-type"] == "application/problem+json"
    unknown = await call(stack.app, "/v1/datasets/nope", key=(await stack.key()).key)
    assert unknown.status == HTTPStatus.NOT_FOUND


async def test_a_page_never_goes_past_the_monthly_quota(stack: Stack) -> None:
    gold = await make_gold(stack)
    plan = await stack.plan(10, 10, records=QUOTA)
    issued = await stack.key(plan)
    await gold.insert_awards(200, LONG_AGO)
    await stack.meter.add(issued.account_id, QUOTA - QUOTA_LEFT)
    nd = await call(
        stack.app, "/v1/datasets/awards?limit=50000", key=issued.key, headers=NDJSON
    )
    lines = [json.loads(line) for line in nd.body.splitlines()]
    assert len(lines) - 1 == QUOTA_LEFT
    assert lines[-1]["_meta"]["has_more"] is True
    assert lines[-1]["_meta"]["next_cursor"]
    assert await stack.meter.month_records(issued.account_id) == QUOTA
    spent = await call(stack.app, "/v1/datasets/awards", key=issued.key)
    assert spent.status == HTTPStatus.PAYMENT_REQUIRED


async def test_json_pages_and_lookups_are_capped_by_the_quota_too(
    stack: Stack,
) -> None:
    gold = await make_gold(stack)
    plan = await stack.plan(10, 10, records=QUOTA)
    issued = await stack.key(plan)
    await gold.insert_awards(200, LONG_AGO)
    await stack.meter.add(issued.account_id, QUOTA - QUOTA_LEFT)
    body = (await call(stack.app, "/v1/datasets/awards", key=issued.key)).json()
    assert len(body["data"]) == QUOTA_LEFT
    assert body["has_more"] is True
    assert await stack.meter.month_records(issued.account_id) == QUOTA
    url = f"/v1/companies/{SUPPLIER}/awards?limit=50"
    assert (await call(stack.app, url, key=issued.key)).status == (
        HTTPStatus.PAYMENT_REQUIRED
    )


async def test_a_dedicated_plan_ranks_by_its_tier_not_its_id(stack: Stack) -> None:
    spec = load_registry().get("awards")
    strict = DatasetRegistry([spec.model_copy(update={"min_plan": "pro"})])
    await make_gold(stack, registry=strict)
    big = await stack.key(await stack.plan(10, 10, tier="scale"))
    small = await stack.key(await stack.plan(10, 10, tier="essential"))
    allowed = await call(stack.app, "/v1/datasets/awards", key=big.key)
    assert allowed.status == HTTPStatus.OK
    denied = await call(stack.app, "/v1/datasets/awards", key=small.key)
    assert denied.status == HTTPStatus.FORBIDDEN


async def test_seeded_plans_have_their_own_tier(stack: Stack) -> None:
    rows = await stack.pool.fetch(
        "SELECT id, tier FROM billing.plans WHERE id IN "
        "('free', 'essential', 'pro', 'scale')"
    )
    assert {r["id"]: r["tier"] for r in rows} == {
        "free": "free",
        "essential": "essential",
        "pro": "pro",
        "scale": "scale",
    }
    with pytest.raises(asyncpg.CheckViolationError):
        await stack.pool.execute(
            "INSERT INTO billing.plans (id, name, requests_per_second, burst, tier) "
            "VALUES ('bad', 'bad', 1, 1, 'gold')"
        )


async def test_open_streams_are_capped_and_the_slot_comes_back(stack: Stack) -> None:
    gold = await make_gold(stack, streams=1)
    issued = await stack.key()
    await gold.insert_awards(5, LONG_AGO)
    started = asyncio.Event()
    release = asyncio.Event()

    async def hold() -> None:
        started.set()
        await release.wait()

    first = asyncio.create_task(
        streamed(stack.app, "/v1/datasets/awards", issued.key, NDJSON, hold)
    )
    await started.wait()
    busy = await call(stack.app, "/v1/datasets/awards", key=issued.key, headers=NDJSON)
    assert busy.status == HTTPStatus.SERVICE_UNAVAILABLE
    assert busy.headers["retry-after"] == "1"
    assert busy.json()["type"].endswith("streams-busy")
    release.set()
    assert (await first).status == HTTPStatus.OK
    again = await call(stack.app, "/v1/datasets/awards", key=issued.key, headers=NDJSON)
    assert again.status == HTTPStatus.OK


async def test_a_client_that_disconnects_releases_everything(stack: Stack) -> None:
    gold = await make_gold(stack, streams=1)
    issued = await stack.key()
    await gold.insert_awards(5, LONG_AGO)

    async def drop() -> None:
        raise ConnectionResetError

    await streamed(stack.app, "/v1/datasets/awards", issued.key, NDJSON, drop)
    assert stack.pool.get_size() == stack.pool.get_idle_size()
    assert await stack.meter.month_records(issued.account_id) == FIVE
    again = await call(stack.app, "/v1/datasets/awards", key=issued.key, headers=NDJSON)
    assert again.status == HTTPStatus.OK


async def test_a_naive_updated_since_is_utc(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key()
    await gold.insert_awards(1, LONG_AGO)
    url = "/v1/datasets/awards?updated_since=2026-01-01T00:00:00"
    assert len((await call(stack.app, url, key=issued.key)).json()["data"]) == 1
    later = "/v1/datasets/awards?updated_since=2026-01-01T00:00:01"
    assert (await call(stack.app, later, key=issued.key)).json()["data"] == []


async def test_the_company_hub_takes_no_parameters(stack: Stack) -> None:
    await make_gold(stack)
    issued = await stack.key()
    reply = await call(stack.app, f"/v1/companies/{SUPPLIER}?uf=SP", key=issued.key)
    assert reply.status == HTTPStatus.UNPROCESSABLE_ENTITY


async def ends_at_rows(stack: Stack, dataset: str) -> None:
    await make_gold(stack)
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_history_state")
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_publish_batches")
    await stack.pool.execute(
        f"ALTER TABLE gold.{dataset} ALTER COLUMN ends_at TYPE date"
    )
    await stack.pool.executemany(
        INSERT_OPEN_ENDED[dataset],
        [("inside", date(2026, 6, 30)), ("before", date(2024, 6, 30)), ("open", None)],
    )


async def ask_dataset(stack: Stack, dataset: str, key: str, query: str) -> Reply:
    return await call(stack.app, f"/v1/datasets/{dataset}?{query}", key=key)


def found(reply: Reply, dataset: str) -> set[str]:
    assert reply.status == HTTPStatus.OK, reply.body
    return {row[OPEN_ENDED[dataset]] for row in reply.json()["data"]}


@pytest.mark.parametrize("plan", ["free", "pro"])
@pytest.mark.parametrize("dataset", sorted(OPEN_ENDED))
async def test_an_ends_at_bound_inside_the_window_reads_the_recent_rows(
    stack: Stack, dataset: str, plan: str
) -> None:
    await ends_at_rows(stack, dataset)
    issued = await stack.key(plan)

    for query, partial in [
        (f"ends_at__gte={INSIDE}", False),
        (f"ends_at__gte={WINDOW_START}", False),
        (f"ends_at__gte={INSIDE}&ends_at__lte=2027-01-01", False),
        ("ends_at=2026-06-30", False),
        ("ends_at__lte=2027-01-01", True),
    ]:
        reply = await ask_dataset(stack, dataset, issued.key, query)
        rows = found(reply, dataset)
        coverage = reply.json()["coverage"]
        assert (coverage["scope"], coverage["partial"]) == ("recent", partial), query
        assert "inside" in rows, query
        assert "open" not in rows, query


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (f"ends_at__gte={BEFORE}", {"inside", "before"}),
        ("ends_at__lte=2025-11-30", {"before"}),
        ("ends_at=2024-06-30", {"before"}),
    ],
)
@pytest.mark.parametrize("dataset", sorted(OPEN_ENDED))
async def test_an_ends_at_bound_before_the_window_needs_history(
    stack: Stack, dataset: str, query: str, expected: set[str]
) -> None:
    await ends_at_rows(stack, dataset)
    free, pro = await stack.key("free"), await stack.key("pro")

    refused = await ask_dataset(stack, dataset, free.key, query)
    paid = await ask_dataset(stack, dataset, pro.key, query)

    assert refused.status == HTTPStatus.FORBIDDEN
    assert refused.json()["type"].endswith("history-required")
    assert refused.json()["window_column"] == "ends_at"
    assert refused.json()["window_start"] == WINDOW_START
    assert found(paid, dataset) == expected
    coverage = paid.json()["coverage"]
    assert (coverage["scope"], coverage["partial"]) == ("full", False)


@pytest.mark.parametrize("plan", ["free", "pro"])
@pytest.mark.parametrize("dataset", sorted(OPEN_ENDED))
async def test_a_row_without_ends_at_is_served_until_a_date_filter_is_sent(
    stack: Stack, dataset: str, plan: str
) -> None:
    await ends_at_rows(stack, dataset)
    issued = await stack.key(plan)

    reply = await ask_dataset(stack, dataset, issued.key, "")

    assert "open" in found(reply, dataset)


def test_only_an_open_ended_window_filter_warns_about_rows_without_a_date() -> None:
    warned = {
        (spec.name, parameter["name"])
        for spec in load_registry()
        for parameter in filter_parameters(spec)
        if "open-ended" in parameter["description"]
    }
    assert warned == {
        (name, f"ends_at{suffix}")
        for name in OPEN_ENDED
        for suffix in ("", "__gte", "__lte")
    }


def test_a_company_lookup_of_a_pruned_dataset_says_it_reads_recent_rows_only() -> None:
    app = FastAPI()
    install_company_routes(app, load_registry())

    warned = {
        path.rsplit("/", 1)[-1]
        for path, operations in app.openapi()["paths"].items()
        if "history=true" in operations["get"].get("description", "")
    }

    assert warned == {
        "procurements",
        "procurement_items",
        "awards",
        "contracts",
        "sanctions",
    }


async def test_stalled_clients_lose_their_stream_slots(stack: Stack) -> None:
    gold = await make_gold(stack, streams=STREAMS)
    gold.feeds.held = HeldPages(idle_seconds=STALL_LIMIT)
    issued = await stack.key()
    await gold.insert_awards(FIVE, LONG_AGO)
    stalled: list[asyncio.Task[Reply]] = []
    for _ in range(STREAMS):
        started = asyncio.Event()

        async def never_read(started: asyncio.Event = started) -> None:
            started.set()
            await asyncio.Event().wait()

        reading = streamed(
            stack.app, "/v1/datasets/awards", issued.key, NDJSON, never_read
        )
        stalled.append(asyncio.create_task(reading))
        await started.wait()

    busy = await call(stack.app, "/v1/datasets/awards", key=issued.key, headers=NDJSON)
    assert busy.status == HTTPStatus.SERVICE_UNAVAILABLE
    assert busy.json()["type"].endswith("streams-busy")

    await asyncio.wait_for(asyncio.gather(*stalled), STALL_LIMIT * 10)
    again = await call(stack.app, "/v1/datasets/awards", key=issued.key, headers=NDJSON)
    assert again.status == HTTPStatus.OK


async def test_a_cut_recent_stream_releases_everything_and_charges_what_was_handed(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(datasets, "CHUNK_BYTES", 1)
    gold = await make_gold(stack, streams=1)
    gold.feeds.held = HeldPages(idle_seconds=STALL_LIMIT)
    issued = await stack.key()
    await gold.insert_awards(FIVE, LONG_AGO)
    bodies = 0

    async def stall_on_the_third() -> None:
        nonlocal bodies
        bodies += 1
        if bodies == THIRD:
            await asyncio.Event().wait()

    reply = await asyncio.wait_for(
        streamed(
            stack.app, "/v1/datasets/awards", issued.key, NDJSON, stall_on_the_third
        ),
        STALL_LIMIT * 10,
    )

    lines = [json.loads(line) for line in reply.body.splitlines()]
    assert len(lines) == THIRD - 1
    assert all("_meta" not in line for line in lines)
    assert await stack.meter.month_records(issued.account_id) == THIRD
    assert stack.pool.get_size() == stack.pool.get_idle_size()
    open_transactions = await stack.pool.fetchval(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
        "AND state LIKE 'idle in transaction%'"
    )
    assert open_transactions == 0
    again = await call(stack.app, "/v1/datasets/awards", key=issued.key, headers=NDJSON)
    assert "_meta" in json.loads(again.body.splitlines()[-1])


async def test_a_slow_recent_client_that_keeps_reading_is_not_cut(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(datasets, "CHUNK_BYTES", 1)
    gold = await make_gold(stack)
    gold.feeds.held = HeldPages(idle_seconds=STALL_LIMIT)
    issued = await stack.key()
    await gold.insert_awards(SMALL, LONG_AGO)

    async def slowly() -> None:
        await asyncio.sleep(STALL_LIMIT / 10)

    began = asyncio.get_running_loop().time()
    reply = await streamed(stack.app, "/v1/datasets/awards", issued.key, NDJSON, slowly)

    assert asyncio.get_running_loop().time() - began > STALL_LIMIT
    assert json.loads(reply.body.splitlines()[-1])["_meta"]["records"] == SMALL


async def test_recent_rows_are_sent_in_chunks_of_about_64_kib(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("scale")
    await gold.insert_awards(BIG, LONG_AGO)

    reply = await call(
        stack.app, f"/v1/datasets/awards?limit={BIG}", key=issued.key, headers=NDJSON
    )

    assert reply.chunks >= len(reply.body) // CHUNK_BYTES
    assert json.loads(reply.body.splitlines()[-1])["_meta"]["records"] == BIG


def test_the_sync_description_says_when_a_response_is_cut() -> None:
    for spec in load_registry():
        description = route_responses(spec, "sync")[200]["description"]
        assert f"reads nothing for {HELD_IDLE_SECONDS:g} seconds" in description
