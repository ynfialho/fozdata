"""Fixtures for bronze tests: MinIO lake, clock and the compose Postgres."""

from collections.abc import Iterator
from typing import Any

import pytest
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
from psycopg import Connection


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
