"""Fixtures for ingest tests: a prefixed MinIO lake and a controllable clock."""

import pytest
from fake_source.clock import FakeClock
from fake_source.lake import PrefixedLake, connect_minio, minio_settings
from lume_lake import LakeClient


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
