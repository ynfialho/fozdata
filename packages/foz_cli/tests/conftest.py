"""Fixtures for CLI tests: MinIO, a controllable clock, the API's stores."""

import os
from collections.abc import AsyncIterator, Iterator
from typing import Any

import asyncpg
import pytest
from api_testing import delete_prefix, scratch_database, unique_prefix, valkey_url
from api_testing.exports import minio_lake
from api_testing.stack import Monotonic, Stack, build_app
from fake_source.clock import FakeClock
from fake_source.database import (
    connect_postgres,
    drop_source_tables,
    unique_source,
)
from fake_source.lake import (
    PrefixedLake,
    connect_minio,
    minio_settings,
    prefixed_parquet,
)
from foz_bronze.parquet import BronzeParquet
from foz_lake import LakeClient
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import sync_playwright
from psycopg import Connection
from redis.asyncio import from_url


@pytest.fixture(scope="session")
def minio() -> LakeClient:
    with pytest.MonkeyPatch.context() as patch:
        return connect_minio(minio_settings(patch))


@pytest.fixture
def lake(minio: LakeClient) -> PrefixedLake:
    return PrefixedLake(minio)


@pytest.fixture
def parquet(lake: PrefixedLake) -> Iterator[BronzeParquet]:
    with prefixed_parquet(lake) as store:
        yield store


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def db() -> Iterator[Connection[Any]]:
    connection = connect_postgres()
    with connection:
        yield connection


@pytest.fixture
def source(db: Connection[Any]) -> Iterator[str]:
    name = unique_source()
    yield name
    drop_source_tables(db, name)


@pytest.fixture(scope="session")
def chromium() -> None:
    with sync_playwright() as playwright:
        try:
            playwright.chromium.launch().close()
        except PlaywrightError as error:
            reason = (
                "Chromium is not installed; run `uv run playwright install chromium`"
            )
            if os.environ.get("CI") == "true":
                pytest.fail(reason + f": {error}")
            pytest.skip(reason)


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture(scope="session")
def billing_db() -> Iterator[str]:
    with scratch_database() as url:
        yield url


@pytest.fixture(scope="session")
def redis_url() -> str:
    return valkey_url()


@pytest.fixture
async def stack(billing_db: str, redis_url: str) -> AsyncIterator[Stack]:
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


@pytest.fixture(scope="session")
def exports_lake() -> Iterator[LakeClient]:
    yield from minio_lake()
