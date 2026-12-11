"""Acceptance tests of T13 over HTTP: keys, rate limits, plan changes, metering."""

import asyncio
import logging
from http import HTTPStatus

import pytest
from api_testing import Reply, call
from api_testing.stack import BROKEN_ROUTE, RECORDS_ROUTE, UPGRADE_URL, Stack
from lume_api.core.errors import PROBLEM_CONTENT_TYPE
from lume_api.core.limits import LIMIT_HEADER, REMAINING_HEADER, RESET_HEADER

pytestmark = pytest.mark.anyio

FREE_BURST = 10
FREE_EXTRA = 5
FREE_RECORDS = 10_000
MAX_PAGE = 50
CACHE_SECONDS = 60
RATE_HEADERS = {LIMIT_HEADER.lower(), REMAINING_HEADER.lower(), RESET_HEADER.lower()}


def assert_problem(reply: Reply, status: HTTPStatus, slug: str) -> None:
    assert reply.status == status
    assert reply.headers["content-type"] == PROBLEM_CONTENT_TYPE
    body = reply.json()
    assert body["status"] == status
    assert body["type"] == f"/problems/{slug}"
    assert body["title"]
    assert body["detail"]


def assert_rate_headers(reply: Reply) -> None:
    assert reply.headers.keys() >= RATE_HEADERS, reply.headers


async def test_no_key_is_401(stack: Stack) -> None:
    reply = await call(stack.app, "/v1/me")
    assert_problem(reply, HTTPStatus.UNAUTHORIZED, "unauthorized")
    assert reply.headers["www-authenticate"].startswith("Bearer")
    assert reply.json()["instance"] == "/v1/me"


@pytest.mark.parametrize(
    "authorization",
    ["Basic abc", "Bearer", "Bearer lume_live_short", "Bearer other_live_" + "x" * 40],
)
async def test_malformed_key_is_401(stack: Stack, authorization: str) -> None:
    reply = await call(stack.app, "/v1/me", headers=[("Authorization", authorization)])
    assert_problem(reply, HTTPStatus.UNAUTHORIZED, "unauthorized")


async def test_unknown_key_is_401(stack: Stack) -> None:
    reply = await call(stack.app, "/v1/me", key="lume_live_" + "a" * 40)
    assert_problem(reply, HTTPStatus.UNAUTHORIZED, "unauthorized")


async def test_revoked_key_is_401(stack: Stack) -> None:
    issued = await stack.key()
    await stack.pool.execute(
        "UPDATE billing.api_keys SET revoked_at = now() WHERE id = $1", issued.key_id
    )
    reply = await call(stack.app, "/v1/me", key=issued.key)
    assert_problem(reply, HTTPStatus.UNAUTHORIZED, "unauthorized")
    assert "revoked" in reply.json()["detail"]


async def test_revocation_of_a_used_key_applies_within_the_cache_ttl(
    stack: Stack,
) -> None:
    issued = await stack.key()
    assert (await call(stack.app, "/v1/me", key=issued.key)).status == HTTPStatus.OK
    await stack.pool.execute(
        "UPDATE billing.api_keys SET revoked_at = now() WHERE id = $1", issued.key_id
    )
    stack.clock.advance(CACHE_SECONDS + 1)
    reply = await call(stack.app, "/v1/me", key=issued.key)
    assert reply.status == HTTPStatus.UNAUTHORIZED


async def test_me_returns_plan_limits_and_usage(stack: Stack) -> None:
    issued = await stack.key("free")
    reply = await call(stack.app, "/v1/me", key=issued.key)
    assert reply.status == HTTPStatus.OK
    assert_rate_headers(reply)
    body = reply.json()
    assert body["account"] == {"id": issued.account_id, "name": issued.account_name}
    assert body["key"] == {"id": issued.key_id, "prefix": issued.display_prefix}
    assert body["plan"] == {"id": "free", "name": "Free"}
    assert body["limits"] == {
        "requests_per_second": 2.0,
        "burst": FREE_BURST,
        "records_per_month": FREE_RECORDS,
        "exports_per_month": 0,
        "snapshots": False,
    }
    assert body["usage"]["records"] == 0
    assert body["usage"]["records_remaining"] == FREE_RECORDS
    assert len(body["usage"]["month"]) == len("2026-12")


async def test_free_plan_gets_429_with_retry_after_past_the_burst(
    stack: Stack,
) -> None:
    issued = await stack.key("free")
    replies = [
        await call(stack.app, "/v1/me", key=issued.key)
        for _ in range(FREE_BURST + FREE_EXTRA)
    ]
    for reply in replies:
        assert_rate_headers(reply)
        assert reply.headers[LIMIT_HEADER.lower()] == str(FREE_BURST)
    assert all(reply.status == HTTPStatus.OK for reply in replies[:FREE_BURST])
    limited = [r for r in replies if r.status == HTTPStatus.TOO_MANY_REQUESTS]
    assert limited
    first = limited[0]
    assert_problem(first, HTTPStatus.TOO_MANY_REQUESTS, "rate-limited")
    assert int(first.headers["retry-after"]) >= 1
    assert first.headers[REMAINING_HEADER.lower()] == "0"
    remaining = [int(r.headers[REMAINING_HEADER.lower()]) for r in replies[:FREE_BURST]]
    assert remaining == sorted(remaining, reverse=True)


async def test_rate_headers_are_on_errors_after_the_key_resolves(stack: Stack) -> None:
    issued = await stack.key("free")
    missing = await call(stack.app, "/v1/nothing-here", key=issued.key)
    assert_problem(missing, HTTPStatus.NOT_FOUND, "not-found")
    assert_rate_headers(missing)
    wrong_method = await call(stack.app, "/v1/me", key=issued.key, method="POST")
    assert_problem(wrong_method, HTTPStatus.METHOD_NOT_ALLOWED, "method-not-allowed")
    assert_rate_headers(wrong_method)
    assert "allow" in wrong_method.headers
    invalid = await call(stack.app, f"{RECORDS_ROUTE}?n=abc", key=issued.key)
    assert_problem(invalid, HTTPStatus.UNPROCESSABLE_ENTITY, "invalid-request")
    assert_rate_headers(invalid)
    assert invalid.json()["errors"]


async def test_unexpected_errors_are_500_problems_with_rate_headers(
    stack: Stack, caplog: pytest.LogCaptureFixture
) -> None:
    issued = await stack.key("free")
    with caplog.at_level(logging.DEBUG, logger="lume_api"):
        reply = await call(stack.app, BROKEN_ROUTE, key=issued.key)
    assert not caplog.records
    assert_problem(reply, HTTPStatus.INTERNAL_SERVER_ERROR, "internal-server-error")
    assert_rate_headers(reply)
    assert "route bug" not in reply.body.decode()


async def test_plan_change_applies_after_the_cache_ttl_without_restart(
    stack: Stack,
) -> None:
    small = await stack.plan(requests_per_second=5, burst=5)
    issued = await stack.key(small)

    async def limit() -> str:
        reply = await call(stack.app, "/v1/me", key=issued.key)
        assert reply.status == HTTPStatus.OK
        return reply.headers[LIMIT_HEADER.lower()]

    assert await limit() == "5"
    await stack.pool.execute(
        "UPDATE billing.plans SET burst = 40, requests_per_second = 20 WHERE id = $1",
        small,
    )
    stack.clock.advance(CACHE_SECONDS - 1)
    assert await limit() == "5"
    stack.clock.advance(2)
    assert await limit() == "40"

    await stack.pool.execute(
        "UPDATE billing.accounts SET plan_id = 'pro' WHERE id = $1", issued.account_id
    )
    assert await limit() == "40"
    stack.clock.advance(CACHE_SECONDS + 1)
    assert await limit() == "200"
    await asyncio.sleep(0.1)
    me = await call(stack.app, "/v1/me", key=issued.key)
    assert me.json()["plan"]["id"] == "pro"


async def test_metered_usage_matches_records_returned_for_three_parallel_accounts(
    stack: Stack,
) -> None:
    accounts = [await stack.key("free") for _ in range(3)]
    readers = [
        await stack.key("free", account=issued.account_name) for issued in accounts
    ]
    plans = {
        issued.key: [
            (index * 7 + offset * 13) % (MAX_PAGE + 1)
            for index in range(FREE_BURST + FREE_EXTRA)
        ]
        for offset, issued in enumerate(accounts)
    }

    async def fetch(key: str, n: int) -> tuple[str, int, int]:
        reply = await call(stack.app, f"{RECORDS_ROUTE}?n={n}", key=key)
        returned = len(reply.json()["data"]) if reply.status == HTTPStatus.OK else 0
        return key, reply.status, returned

    results = await asyncio.gather(
        *(fetch(key, n) for key, sizes in plans.items() for n in sizes)
    )
    statuses = {status for _, status, _ in results}
    assert statuses == {HTTPStatus.OK, HTTPStatus.TOO_MANY_REQUESTS}
    returned = {
        issued.account_id: sum(n for key, _, n in results if key == issued.key)
        for issued in accounts
    }
    assert all(total > 0 for total in returned.values())

    for issued, reader in zip(accounts, readers, strict=True):
        me = await call(stack.app, "/v1/me", key=reader.key)
        assert me.json()["usage"]["records"] == returned[issued.account_id]

    flushed = await stack.meter.flush()
    assert {p.account_id for p in flushed} == set(returned)
    rows = await stack.pool.fetch(
        "SELECT account_id, sum(records) AS records FROM billing.usage_daily "
        "WHERE account_id = ANY($1::bigint[]) GROUP BY account_id",
        list(returned),
    )
    assert {row["account_id"]: row["records"] for row in rows} == returned
    assert await stack.meter.flush() == []


async def test_spent_quota_is_402_with_an_upgrade_link(stack: Stack) -> None:
    tiny = await stack.plan(requests_per_second=100, burst=100, records=5)
    issued = await stack.key(tiny)
    first = await call(stack.app, f"{RECORDS_ROUTE}?n=3", key=issued.key)
    second = await call(stack.app, f"{RECORDS_ROUTE}?n=3", key=issued.key)
    assert (first.status, second.status) == (HTTPStatus.OK, HTTPStatus.OK)
    blocked = await call(stack.app, f"{RECORDS_ROUTE}?n=1", key=issued.key)
    assert_problem(blocked, HTTPStatus.PAYMENT_REQUIRED, "quota-exceeded")
    assert_rate_headers(blocked)
    body = blocked.json()
    assert body["upgrade_url"] == UPGRADE_URL
    assert (body["records_used"], body["records_quota"]) == (6, 5)
    assert UPGRADE_URL in blocked.headers["link"]
    slashed = await call(stack.app, "/v1/me/", key=issued.key)
    assert slashed.status != HTTPStatus.PAYMENT_REQUIRED
    me = await call(stack.app, "/v1/me", key=issued.key)
    assert me.status == HTTPStatus.OK
    assert me.json()["usage"] == {
        "month": me.json()["usage"]["month"],
        "records": 6,
        "records_remaining": 0,
    }
