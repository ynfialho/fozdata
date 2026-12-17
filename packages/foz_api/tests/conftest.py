"""Fixtures for API tests: a scratch billing database, Valkey and the app."""

from collections.abc import AsyncGenerator, Generator

import asyncpg
import pytest
from api_testing import delete_prefix, scratch_database, unique_prefix, valkey_url
from api_testing.stack import Monotonic, Stack, build_app
from redis.asyncio import from_url


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture(scope="session")
def billing_db() -> Generator[str]:
    with scratch_database() as url:
        yield url


@pytest.fixture(scope="session")
def redis_url() -> str:
    return valkey_url()


@pytest.fixture
async def stack(billing_db: str, redis_url: str) -> AsyncGenerator[Stack]:
    pool = await asyncpg.create_pool(billing_db, min_size=1, max_size=10)
    redis = from_url(redis_url)
    prefix = unique_prefix()
    clock = Monotonic()
    app, meter = build_app(pool, redis, prefix, clock)
    try:
        yield Stack(app, pool, redis, meter, clock, prefix)
    finally:
        await delete_prefix(redis, prefix)
        await redis.aclose()
        await pool.close()
