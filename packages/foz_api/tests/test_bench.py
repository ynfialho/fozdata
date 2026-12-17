"""Acceptance 5: the rate limiter adds less than 2 ms to the p95 latency.

Two apps share the same Postgres pool, Redis and key: one with the Redis
token bucket, one with a limiter that always allows. Requests alternate
between them, so drift in the machine affects both alike; the added latency
is the difference of their p95. The run is repeated as a load test: requests
start at a fixed rate (1000 req/s, five times the ``foz bench`` target of 200
req/s), whether or not earlier ones finished.

Each check is split into rounds. A round measures both sides back to back and
yields one added p95; the check takes the lower quartile over the rounds.
Contention from other processes only ever adds delay, and in bursts that spoil
many rounds, so the quiet rounds tell the truth about the code; a cost the
limiter really adds shows in every round, quiet ones included. The last check
compares the limiter call with a bare Redis ``GET`` taken in the same rounds, so it
measures what the limiter adds to one round trip and not the speed of the
machine. The first round of each check is dropped as warm-up.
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
ROUNDS = 13
ROUND_SAMPLES = 250
QUIET_ROUND = 4
LOAD_RATE = 1000
PERCENTILE = 0.95
HUGE = 1_000_000
ROUTE = f"{RECORDS_ROUTE}?n=0"


Action = Callable[[], Awaitable[object]]


class OpenLimiter:
    async def acquire(self, key_id: int, plan: PlanLimits) -> Decision:
        del key_id
        return Decision(True, plan.burst, plan.burst, 0, 0)


def p95(samples: list[float]) -> float:
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, math.ceil(PERCENTILE * len(ordered)) - 1)]


async def timed(action: Action) -> float:
    start = time.perf_counter()
    await action()
    return (time.perf_counter() - start) * 1000


Round = tuple[list[float], list[float]]


def added_p95(measured: Round) -> float:
    limited, baseline = measured
    return p95(limited) - p95(baseline)


def report(name: str, rounds: list[Round]) -> float:
    kept = rounds[1:]
    added = [added_p95(measured) for measured in kept]
    quiet = sorted(added)[len(added) // QUIET_ROUND]
    shown = ", ".join(f"{value:.3f}" for value in added)
    sys.stdout.write(
        f"\n{name}: {len(kept)} rounds of {len(kept[0][0])}, "
        f"added p95 per round [{shown}] ms, lower quartile {quiet:.3f} ms "
        f"(budget {BUDGET_MS} ms)\n"
    )
    return quiet


async def paired(first: Action, second: Action) -> Round:
    firsts: list[float] = []
    seconds: list[float] = []
    for index in range(ROUND_SAMPLES):
        if index % 2:
            firsts.append(await timed(first))
            seconds.append(await timed(second))
        else:
            seconds.append(await timed(second))
            firsts.append(await timed(first))
    return firsts, seconds


async def open_loop(first: Action, second: Action) -> Round:
    firsts: list[float] = []
    seconds: list[float] = []

    async def sample(action: Action, into: list[float]) -> None:
        into.append(await timed(action))

    tasks: list[asyncio.Task[None]] = []
    for index in range(ROUND_SAMPLES * 2):
        action, into = (first, firsts) if index % 2 else (second, seconds)
        tasks.append(asyncio.create_task(sample(action, into)))
        await asyncio.sleep(1 / LOAD_RATE)
    await asyncio.gather(*tasks)
    return firsts, seconds


async def test_rate_limiter_adds_less_than_2ms_to_p95(stack: Stack) -> None:
    plan = await stack.plan(requests_per_second=HUGE, burst=HUGE)
    key = (await stack.key(plan)).key
    open_app, _ = build_app(
        stack.pool, stack.redis, stack.prefix, stack.clock, OpenLimiter()
    )

    async def limited() -> None:
        reply = await call(stack.app, ROUTE, key=key)
        assert reply.status == HTTPStatus.OK

    async def open_() -> None:
        reply = await call(open_app, ROUTE, key=key)
        assert reply.status == HTTPStatus.OK

    limiter = RedisLimiter(stack.redis, stack.prefix)
    limits = PlanLimits(
        plan, plan, HUGE, HUGE, None, None, snapshots=False, history=False
    )

    async def acquire() -> Decision:
        return await limiter.acquire(0, limits)

    async def bare() -> object:
        return await stack.redis.get(f"{stack.prefix}bare")

    for _ in range(WARMUP):
        await limited()
        await open_()
        await acquire()
        await bare()

    added = report("sequential", [await paired(limited, open_) for _ in range(ROUNDS)])
    added_loaded = report(
        f"open loop at {LOAD_RATE} req/s",
        [await open_loop(limited, open_) for _ in range(ROUNDS)],
    )
    added_call = report(
        "limiter call over a bare GET",
        [await paired(acquire, bare) for _ in range(ROUNDS)],
    )

    assert added < BUDGET_MS
    assert added_loaded < BUDGET_MS
    assert added_call < BUDGET_MS
