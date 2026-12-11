"""Fixtures for CLI tests: a prefixed MinIO lake and a controllable clock."""

import os
from collections.abc import Iterator
from typing import Any

import pytest
from fake_source.clock import FakeClock
from fake_source.database import (
    connect_postgres,
    drop_source_tables,
    unique_source,
)
from fake_source.lake import PrefixedLake, connect_minio, minio_settings
from lume_lake import LakeClient
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import sync_playwright
from psycopg import Connection


@pytest.fixture(scope="session")
def minio() -> LakeClient:
    with pytest.MonkeyPatch.context() as patch:
        return connect_minio(minio_settings(patch))


@pytest.fixture
def lake(minio: LakeClient) -> PrefixedLake:
    return PrefixedLake(minio)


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
