"""Acceptance 5: the rate limiter adds less than 2 ms to the p95 latency.

Two apps share the same Postgres pool, Redis and key: one with the Redis
token bucket, one with a limiter that always allows. Requests alternate
between them, so drift in the machine affects both alike; the added latency
is the difference of their p95. The run is repeated as a load test: requests
start at a fixed rate (1000 req/s, five times the ``foz bench`` target of 200
req/s), whether or not earlier ones finished.
The numbers are written to stdout; see them with ``pytest -s``:

    uv run pytest packages/foz_api/tests/test_bench.py -s
"""

import asyncio
import math
import sys
import time
from collections.abc import Awaitable, Callable
from http import HTTPStatus

import pytest
from api_testing import call
from api_testing.stack import RECORDS_ROUTE, Stack, build_app
from foz_api.core.auth import PlanLimits
from foz_api.core.limits import Decision, RedisLimiter

pytestmark = [pytest.mark.anyio, pytest.mark.performance]

BUDGET_MS = 2.0
WARMUP = 200
SAMPLES = 3000
LOAD_RATE = 1000
LOAD_REQUESTS = 3000
PERCENTILE = 0.95
HUGE = 1_000_000
ROUTE = f"{RECORDS_ROUTE}?n=0"


class OpenLimiter:
    async def acquire(self, key_id: int, plan: PlanLimits) -> Decision:
        del key_id
        return Decision(True, plan.burst, plan.burst, 0, 0)


def p95(samples: list[float]) -> float:
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, math.ceil(PERCENTILE * len(ordered)) - 1)]


async def timed(action: Callable[[], Awaitable[object]]) -> float:
    start = time.perf_counter()
    await action()
    return (time.perf_counter() - start) * 1000


def report(name: str, limited: list[float], open_: list[float]) -> float:
    added = p95(limited) - p95(open_)
    sys.stdout.write(
        f"\n{name}: n={len(limited)} p95 with limiter {p95(limited):.3f} ms, "
        f"without {p95(open_):.3f} ms, added {added:.3f} ms "
        f"(budget {BUDGET_MS} ms)\n"
    )
    return added


async def test_rate_limiter_adds_less_than_2ms_to_p95(stack: Stack) -> None:
    plan = await stack.plan(requests_per_second=HUGE, burst=HUGE)
    key = (await stack.key(plan)).key
    open_app, _ = build_app(
        stack.pool, stack.redis, stack.prefix, stack.clock, OpenLimiter()
    )
    apps = {"limited": stack.app, "open": open_app}

    async def hit(name: str) -> None:
        reply = await call(apps[name], ROUTE, key=key)
        assert reply.status == HTTPStatus.OK

    for _ in range(WARMUP):
        for name in apps:
            await hit(name)

    sequential: dict[str, list[float]] = {name: [] for name in apps}
    for index in range(SAMPLES):
        order = ("limited", "open") if index % 2 else ("open", "limited")
        for name in order:
            sequential[name].append(await timed(lambda n=name: hit(n)))
    added = report("sequential", sequential["limited"], sequential["open"])

    loaded: dict[str, list[float]] = {name: [] for name in apps}

    async def sample(name: str) -> None:
        loaded[name].append(await timed(lambda: hit(name)))

    tasks: list[asyncio.Task[None]] = []
    for index in range(LOAD_REQUESTS):
        name = "limited" if index % 2 else "open"
        tasks.append(asyncio.create_task(sample(name)))
        await asyncio.sleep(1 / LOAD_RATE)
    await asyncio.gather(*tasks)
    added_loaded = report(
        f"open loop at {LOAD_RATE} req/s", loaded["limited"], loaded["open"]
    )

    limiter = RedisLimiter(stack.redis, stack.prefix)
    limits = PlanLimits(
        plan, plan, HUGE, HUGE, None, None, snapshots=False, history=False
    )
    calls = [await timed(lambda: limiter.acquire(0, limits)) for _ in range(SAMPLES)]
    sys.stdout.write(f"limiter call alone: p95 {p95(calls):.3f} ms\n")

    assert added < BUDGET_MS
    assert added_loaded < BUDGET_MS
    assert p95(calls) < BUDGET_MS
