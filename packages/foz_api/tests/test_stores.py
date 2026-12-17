"""The token bucket, the meter and the migrations against Valkey and Postgres."""

import asyncio
import contextlib
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, date, datetime
from http import HTTPStatus
from typing import Any, cast

import asyncpg
import pytest
from api_testing import call, delete_prefix, unique_prefix
from api_testing.stack import TIMEZONE, UPGRADE_URL, Stack
from foz_api.core.auth import (
    KeyIssueError,
    PlanLimits,
    PostgresKeyStore,
    create_key,
    hash_key,
)
from foz_api.core.limits import RedisLimiter
from foz_api.core.metering import Meter, MeterConfig
from foz_api.http import app as app_module
from foz_api.http.app import flush_forever, open_connections
from foz_api.http.server import create_app_from_settings
from foz_api.migrations import LOCK_ID, Migration, migrate, migrations
from foz_api.settings import ApiSettings
from foz_common.settings import Settings
from redis.asyncio import from_url

pytestmark = pytest.mark.anyio

BURST = 3
FAST = PlanLimits(
    "fast", "Fast", 100.0, BURST, None, None, snapshots=True, history=True
)
SEEDED_PLANS = {"free", "essential", "pro", "scale"}
DAY_RECORDS = 40
LATE_RECORDS = 2
FLUSH_INTERVAL = "0.05"
MAX_TTL_MS = 1100
SLOW_WRITE = 0.1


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
    await stack.meter.add(issued.account_id, DAY_RECORDS)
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
    assert [m.version for m in migrations()] == [
        "0001_billing",
        "0002_plan_tier",
        "0003_exports",
        "0004_plan_history",
    ]


async def test_seeded_plans_say_whether_they_read_history(stack: Stack) -> None:
    rows = await stack.pool.fetch(
        "SELECT id, history FROM billing.plans WHERE id = ANY($1)",
        list(SEEDED_PLANS),
    )
    assert {row["id"]: row["history"] for row in rows} == {
        "free": False,
        "essential": True,
        "pro": True,
        "scale": True,
    }


async def test_history_backfill_follows_the_tier_not_the_id(stack: Stack) -> None:
    backfill = next(
        statement
        for statement in migrations()[3].sql.split(";")
        if statement.lstrip().startswith("UPDATE")
    )
    async with stack.pool.acquire() as connection:
        transaction = connection.transaction()
        await transaction.start()
        try:
            await connection.execute(
                "INSERT INTO billing.plans (id, name, requests_per_second, burst, "
                "tier, history) VALUES "
                "('custom_free', 'Custom', 1, 1, 'free', false), "
                "('custom_pro', 'Custom', 1, 1, 'pro', false)"
            )
            await connection.execute(backfill)
            rows = await connection.fetch(
                "SELECT id, history FROM billing.plans WHERE id LIKE 'custom_%'"
            )
        finally:
            await transaction.rollback()
    assert {row["id"]: row["history"] for row in rows} == {
        "custom_free": False,
        "custom_pro": True,
    }


async def test_resolved_key_carries_its_plans_history_flag(stack: Stack) -> None:
    issued = await stack.key("free")
    principal = await PostgresKeyStore(stack.pool).resolve(hash_key(issued.key))
    assert principal is not None
    assert principal.plan.history is False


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
    monkeypatch.setenv("FOZ_DATABASE_URL", billing_db)
    monkeypatch.setenv("FOZ_VALKEY_URL", redis_url)
    monkeypatch.setenv("FOZ_API_REDIS_PREFIX", prefix)
    monkeypatch.setenv("FOZ_API_FLUSH_INTERVAL_SECONDS", FLUSH_INTERVAL)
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


async def test_add_seeds_the_month_total_for_unlimited_plans(stack: Stack) -> None:
    issued = await stack.key("scale")
    await stack.pool.execute(
        "INSERT INTO billing.usage_daily (account_id, day, records) "
        "VALUES ($1, $2, $3)",
        issued.account_id,
        stack.meter.today().replace(day=1),
        DAY_RECORDS,
    )
    await stack.meter.add(issued.account_id, LATE_RECORDS)
    assert await stack.meter.month_records(issued.account_id) == (
        DAY_RECORDS + LATE_RECORDS
    )


class SlowPool:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @contextlib.asynccontextmanager
    async def acquire(self) -> AsyncGenerator[Any]:
        await asyncio.sleep(SLOW_WRITE)
        async with self.pool.acquire() as connection:
            yield connection


async def test_cancelling_a_flush_does_not_lose_counts(stack: Stack) -> None:
    issued = await stack.key("free")
    slow = Meter(
        stack.redis,
        cast("asyncpg.Pool", SlowPool(stack.pool)),
        MeterConfig(stack.prefix, TIMEZONE, UPGRADE_URL),
    )
    await stack.meter.add(issued.account_id, DAY_RECORDS)
    task = asyncio.create_task(slow.flush())
    await asyncio.sleep(SLOW_WRITE / 4)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(SLOW_WRITE * 2)
    stored = await stack.pool.fetchval(
        "SELECT sum(records) FROM billing.usage_daily WHERE account_id = $1",
        issued.account_id,
    )
    assert stored == DAY_RECORDS
    assert await stack.meter.flush() == []


async def test_stop_event_ends_the_flush_loop_without_cancelling(
    stack: Stack,
) -> None:
    issued = await stack.key("free")
    await stack.meter.add(issued.account_id, DAY_RECORDS)
    stop = asyncio.Event()
    loop = asyncio.create_task(flush_forever(stack.meter, 0.01, stop))
    await asyncio.sleep(0.05)
    stop.set()
    await loop
    stored = await stack.pool.fetchval(
        "SELECT sum(records) FROM billing.usage_daily WHERE account_id = $1",
        issued.account_id,
    )
    assert stored == DAY_RECORDS


async def test_failed_migration_keeps_earlier_ones_and_releases_the_lock(
    stack: Stack,
) -> None:
    suffix = uuid.uuid4().hex[:8]
    good = Migration(f"9001_ok_{suffix}", f"CREATE TABLE billing.t_{suffix} (id int)")
    bad = Migration(f"9002_bad_{suffix}", "SELECT 1 / 0")
    async with stack.pool.acquire() as connection:
        with pytest.raises(asyncpg.DivisionByZeroError):
            await migrate(connection, [good, bad])
    try:
        rows = await stack.pool.fetch(
            "SELECT version FROM billing.schema_migrations WHERE version LIKE $1",
            f"%{suffix}",
        )
        assert [row["version"] for row in rows] == [good.version]
        async with stack.pool.acquire() as other:
            assert await other.fetchval("SELECT pg_try_advisory_lock($1)", LOCK_ID)
            await other.execute("SELECT pg_advisory_unlock($1)", LOCK_ID)
    finally:
        await stack.pool.execute(f"DROP TABLE billing.t_{suffix}")
        await stack.pool.execute(
            "DELETE FROM billing.schema_migrations WHERE version = $1", good.version
        )


def settings_for(billing_db: str, redis_url: str, prefix: str) -> tuple[Any, Any]:
    settings = Settings.model_validate(
        {"database_url": billing_db, "valkey_url": redis_url}
    )
    return settings, ApiSettings.model_validate({"redis_prefix": prefix})


async def test_open_connections_closes_the_pool_when_migrations_fail(
    billing_db: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[asyncpg.Pool] = []
    original = asyncpg.create_pool

    async def create_pool(*args: Any, **kwargs: Any) -> asyncpg.Pool:
        pool = await original(*args, **kwargs)
        opened.append(pool)
        return pool

    async def broken(connection: Any) -> list[str]:
        del connection
        msg = "migration failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(asyncpg, "create_pool", create_pool)
    monkeypatch.setattr(app_module, "migrate", broken)
    with pytest.raises(RuntimeError, match="migration failed"):
        await open_connections(*settings_for(billing_db, redis_url, unique_prefix()))
    assert [pool.is_closing() for pool in opened] == [True]


async def test_shutdown_closes_connections_when_the_last_flush_fails(
    billing_db: str, redis_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FOZ_DATABASE_URL", billing_db)
    monkeypatch.setenv("FOZ_VALKEY_URL", redis_url)
    monkeypatch.setenv("FOZ_API_REDIS_PREFIX", unique_prefix())
    app = create_app_from_settings()

    async def failing() -> list[Any]:
        msg = "flush failed"
        raise RuntimeError(msg)

    with pytest.raises(RuntimeError, match="flush failed"):
        async with app.router.lifespan_context(app):
            monkeypatch.setattr(app.state.services.meter, "flush", failing)
    assert app.state.connections.pool.is_closing()
