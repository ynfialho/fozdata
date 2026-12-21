"""The API under test: real services over a scratch database and Redis prefix.

``build_app`` wires the Postgres key store, the Redis token bucket and the
Redis meter, with a controllable monotonic clock for the plan cache, and
mounts a test route that returns ``n`` records and meters them, as dataset
routes will.
"""

import uuid
from dataclasses import dataclass
from typing import Any

import asyncpg
from fastapi import FastAPI, Request
from foz_api.core.auth import Authenticator, IssuedKey, PostgresKeyStore, create_key
from foz_api.core.limits import Limiter, RedisLimiter
from foz_api.core.metering import Meter, MeterConfig
from foz_api.http.app import Services, charge, create_app
from foz_common.clock import zone_of
from redis.asyncio import Redis

RECORDS_ROUTE = "/v1/test/records"
BROKEN_ROUTE = "/v1/test/broken"
UPGRADE_URL = "https://example.test/upgrade"
TIMEZONE = zone_of("America/Sao_Paulo")


@dataclass
class Monotonic:
    """A monotonic clock that moves only when told to."""

    now: float = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@dataclass
class Stack:
    """The app under test and the stores behind it."""

    app: FastAPI
    pool: asyncpg.Pool
    redis: Redis
    meter: Meter
    clock: Monotonic
    prefix: str

    async def key(self, plan: str = "free", account: str | None = None) -> IssuedKey:
        name = account or f"acct-{uuid.uuid4().hex[:10]}"
        async with self.pool.acquire() as connection:
            return await create_key(connection, name, plan)

    async def plan(
        self,
        requests_per_second: float,
        burst: int,
        records: int | None = None,
        tier: str = "free",
    ) -> str:
        plan_id = f"p{uuid.uuid4().hex[:10]}"
        await self.pool.execute(
            "INSERT INTO billing.plans (id, name, requests_per_second, burst, "
            "records_per_month, tier) VALUES ($1, $1, $2, $3, $4, $5)",
            plan_id,
            requests_per_second,
            burst,
            records,
            tier,
        )
        return plan_id


async def records(request: Request, n: int) -> dict[str, Any]:
    """Return ``n`` records and meter them."""
    await charge(request, n)
    return {"data": [{"i": i} for i in range(n)]}


async def broken() -> None:
    """Fail the way a bug in a route would."""
    msg = "route bug"
    raise RuntimeError(msg)


def build_app(
    pool: asyncpg.Pool,
    redis: Redis,
    prefix: str,
    clock: Monotonic,
    limiter: Limiter | None = None,
) -> tuple[FastAPI, Meter]:
    """Return the app over real services, and its meter."""
    meter = Meter(redis, pool, MeterConfig(prefix, TIMEZONE, UPGRADE_URL))
    services = Services(
        authenticator=Authenticator(PostgresKeyStore(pool), clock=clock),
        limiter=limiter or RedisLimiter(redis, prefix),
        meter=meter,
    )
    app = create_app(services)
    app.add_api_route(RECORDS_ROUTE, records, methods=["GET"])
    app.add_api_route(BROKEN_ROUTE, broken, methods=["GET"])
    return app, meter
