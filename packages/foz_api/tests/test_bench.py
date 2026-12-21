"""Acceptance 5: the rate limiter adds less than 2 ms to the p95 latency.

Two apps share the same Postgres pool, Redis and key: one with the Redis
token bucket, one with a limiter that always allows. Requests alternate
between them, so drift in the machine affects both alike; the added latency
is the difference of their p95. The run is repeated as a load test: requests
start at a fixed rate (1000 req/s, five times the ``foz bench`` target of 200
req/s), whether or not earlier ones finished.

Each check is split into rounds. A round measures both sides back to back and
yields one added p95. Contention from other processes only ever adds delay, and
it hits some rounds and not others. Rounds are therefore ranked by the p95 of
their baseline side, the one that does not run the limiter, and the check keeps
the half with the lowest baseline p95: the rounds in which the machine was
quiet. Ranking by the baseline does not look at the limiter's numbers, so it
cannot pick rounds that flatter the limiter; the check asserts the median of
the added p95 over those rounds. A cost the limiter really adds shows in every
round, quiet ones included. The last check compares the limiter call with a
bare Redis ``GET`` taken in the same rounds, so it measures what the limiter
adds to one round trip and not the speed of the machine; the raw p95 of the
limiter call over the same quiet rounds is asserted too. The first round of
each check is dropped as warm-up, and the open loop is one continuous run whose
samples are split into rounds by arrival order.
The numbers are written to stdout; see them with ``pytest -s``:

    uv run pytest packages/foz_api/tests/test_bench.py -s
"""

import asyncio
import math
import statistics
import sys
import time
from collections.abc import Awaitable, Callable
from http import HTTPStatus

import pytest
from api_testing import call
from api_testing.stack import RECORDS_ROUTE, Stack, build_app
from foz_api.core.auth import PlanLimits
from foz_api.core.limits import Decision, RedisLimiter

pytestmark = [pytest.mark.anyio, pytest.mark.performance, pytest.mark.bench]

BUDGET_MS = 2.0
WARMUP = 200
ROUNDS = 13
ROUND_SAMPLES = 250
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


def quiet_rounds(rounds: list[Round]) -> list[Round]:
    kept = sorted(rounds[1:], key=lambda measured: p95(measured[1]))
    return kept[: len(kept) // 2]


def median_added(rounds: list[Round]) -> float:
    return statistics.median(p95(limited) - p95(base) for limited, base in rounds)


def median_limited(rounds: list[Round]) -> float:
    return statistics.median(p95(limited) for limited, _ in rounds)


def report(name: str, rounds: list[Round]) -> list[Round]:
    quiet = quiet_rounds(rounds)
    shown = ", ".join(f"{p95(limited) - p95(base):.3f}" for limited, base in rounds[1:])
    sys.stdout.write(
        f"\n{name}: {len(rounds) - 1} rounds of {len(rounds[0][0])}, "
        f"added p95 per round [{shown}] ms; {len(quiet)} quietest rounds: "
        f"median added {median_added(quiet):.3f} ms, "
        f"median limited p95 {median_limited(quiet):.3f} ms "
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


async def open_loop(first: Action, second: Action) -> list[Round]:
    per_round = ROUND_SAMPLES * 2
    latencies = [0.0] * (per_round * ROUNDS)

    async def sample(index: int, action: Action) -> None:
        latencies[index] = await timed(action)

    tasks: list[asyncio.Task[None]] = []
    for index in range(len(latencies)):
        tasks.append(asyncio.create_task(sample(index, first if index % 2 else second)))
        await asyncio.sleep(1 / LOAD_RATE)
    await asyncio.gather(*tasks)
    rounds: list[Round] = []
    for start in range(0, len(latencies), per_round):
        chunk = latencies[start : start + per_round]
        rounds.append((chunk[1::2], chunk[0::2]))
    return rounds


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

    sequential = report(
        "sequential", [await paired(limited, open_) for _ in range(ROUNDS)]
    )
    loaded = report(f"open loop at {LOAD_RATE} req/s", await open_loop(limited, open_))
    call_rounds = report(
        "limiter call over a bare GET",
        [await paired(acquire, bare) for _ in range(ROUNDS)],
    )

    assert median_added(sequential) < BUDGET_MS
    assert median_added(loaded) < BUDGET_MS
    assert median_added(call_rounds) < BUDGET_MS
    assert median_limited(call_rounds) < BUDGET_MS
