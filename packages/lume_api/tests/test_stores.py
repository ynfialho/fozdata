"""The token bucket, the meter and the migrations against Valkey and Postgres."""

import asyncio
from datetime import UTC, date, datetime
from http import HTTPStatus
from typing import Any, cast

import asyncpg
import pytest
from api_testing import call, delete_prefix, unique_prefix
from api_testing.stack import TIMEZONE, UPGRADE_URL, Stack
from lume_api.core.auth import KeyIssueError, PlanLimits, create_key
from lume_api.core.limits import RedisLimiter
from lume_api.core.metering import Meter, MeterConfig
from lume_api.http.app import create_app_from_settings
from lume_api.migrations import migrate, migrations
from redis.asyncio import from_url

pytestmark = pytest.mark.anyio

BURST = 3
FAST = PlanLimits("fast", "Fast", 100.0, BURST, None, None, snapshots=True)
SEEDED_PLANS = {"free", "essential", "pro", "scale"}
DAY_RECORDS = 40
LATE_RECORDS = 2
FLUSH_INTERVAL = "0.05"
MAX_TTL_MS = 1100


async def test_bucket_allows_the_burst_then_refills(stack: Stack) -> None:
    limiter = RedisLimiter(stack.redis, stack.prefix)
    decisions = [await limiter.acquire(1, FAST) for _ in range(BURST + 1)]
    assert [d.allowed for d in decisions] == [True] * BURST + [False]
    assert [d.remaining for d in decisions] == [2, 1, 0, 0]
    assert decisions[-1].retry_after == 1
    assert decisions[-1].reset_seconds == 1
    ttl = await stack.redis.pttl(limiter.bucket_key(1))
    assert 0 < ttl <= MAX_TTL_MS
    await asyncio.sleep(0.05)
    assert (await limiter.acquire(1, FAST)).allowed


async def test_buckets_are_per_key(stack: Stack) -> None:
    limiter = RedisLimiter(stack.redis, stack.prefix)
    for _ in range(BURST + 1):
        await limiter.acquire(1, FAST)
    assert (await limiter.acquire(2, FAST)).allowed


async def test_month_total_is_seeded_from_usage_daily(stack: Stack) -> None:
    issued = await stack.key("free")
    today = stack.meter.today()
    await stack.pool.execute(
        "INSERT INTO billing.usage_daily (account_id, day, records) "
        "VALUES ($1, $2, $3), ($1, $4, 999)",
        issued.account_id,
        today.replace(day=1),
        DAY_RECORDS,
        date(today.year - 1, 1, 1),
    )
    assert await stack.meter.month_records(issued.account_id) == DAY_RECORDS
    await stack.meter.add(issued.account_id, LATE_RECORDS)
    await stack.meter.add(issued.account_id, 0)
    assert await stack.meter.month_records(issued.account_id) == (
        DAY_RECORDS + LATE_RECORDS
    )


async def test_days_follow_the_metering_timezone(stack: Stack) -> None:
    late_utc = datetime(2027, 1, 1, 2, 0, tzinfo=UTC)
    meter = Meter(
        stack.redis,
        stack.pool,
        MeterConfig(stack.prefix, TIMEZONE, UPGRADE_URL),
        clock=lambda: late_utc,
    )
    assert meter.today() == date(2026, 12, 31)


class BrokenPool:
    def acquire(self) -> Any:
        msg = "database down"
        raise OSError(msg)


async def test_failed_flush_returns_counts_to_redis(stack: Stack) -> None:
    issued = await stack.key("free")
    broken = Meter(
        stack.redis,
        cast("asyncpg.Pool", BrokenPool()),
        MeterConfig(stack.prefix, TIMEZONE, UPGRADE_URL),
    )
    await broken.add(issued.account_id, DAY_RECORDS)
    with pytest.raises(OSError, match="database down"):
        await broken.flush()
    moved = await stack.meter.flush()
    assert [(p.account_id, p.records) for p in moved] == [
        (issued.account_id, DAY_RECORDS)
    ]


async def test_migrations_are_idempotent_and_seed_the_plans(stack: Stack) -> None:
    async with stack.pool.acquire() as connection:
        assert await migrate(connection) == []
    rows = await stack.pool.fetch("SELECT id FROM billing.plans")
    assert {row["id"] for row in rows} >= SEEDED_PLANS
    assert [m.version for m in migrations()] == ["0001_billing"]


async def test_create_key_refuses_unknown_plans_and_plan_mismatches(
    stack: Stack,
) -> None:
    issued = await stack.key("free")
    async with stack.pool.acquire() as connection:
        with pytest.raises(KeyIssueError, match="unknown plan"):
            await create_key(connection, "someone", "gold")
        with pytest.raises(KeyIssueError, match="is on plan 'free'"):
            await create_key(connection, issued.account_name, "pro")
        second = await create_key(connection, issued.account_name, "free", "test")
    assert second.account_id == issued.account_id
    assert second.key.startswith("lume_test_")
    stored = await stack.pool.fetchval(
        "SELECT key_hash FROM billing.api_keys WHERE id = $1", second.key_id
    )
    assert second.key not in stored


async def test_app_from_settings_serves_and_flushes(
    stack: Stack,
    billing_db: str,
    redis_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prefix = unique_prefix()
    monkeypatch.setenv("LUME_DATABASE_URL", billing_db)
    monkeypatch.setenv("LUME_VALKEY_URL", redis_url)
    monkeypatch.setenv("LUME_API_REDIS_PREFIX", prefix)
    monkeypatch.setenv("LUME_API_FLUSH_INTERVAL_SECONDS", FLUSH_INTERVAL)
    issued = await stack.key("free")
    app = create_app_from_settings()
    try:
        async with app.router.lifespan_context(app):
            reply = await call(app, "/v1/me", key=issued.key)
            assert reply.status == HTTPStatus.OK
            await app.state.services.meter.add(issued.account_id, DAY_RECORDS)
            await asyncio.sleep(float(FLUSH_INTERVAL) * 4)
            await app.state.services.meter.add(issued.account_id, LATE_RECORDS)
        total = await stack.pool.fetchval(
            "SELECT sum(records) FROM billing.usage_daily WHERE account_id = $1",
            issued.account_id,
        )
        assert total == DAY_RECORDS + LATE_RECORDS
    finally:
        client = from_url(redis_url)
        await delete_prefix(client, prefix)
        await client.aclose()
