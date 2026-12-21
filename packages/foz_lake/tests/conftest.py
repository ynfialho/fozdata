"""Fixtures for lake tests, which run against a local MinIO only."""

import uuid
from collections.abc import Iterator

import pytest
from foz_common.settings import Settings
from foz_lake import LakeClient
from services import check_lake, lake_environment

RUN_PREFIX = f"tests/{uuid.uuid4().hex}/"


@pytest.fixture(scope="session")
def lake_settings() -> Iterator[Settings]:
    with pytest.MonkeyPatch.context() as patch:
        for name, value in lake_environment().items():
            patch.setenv(name, value)
        yield Settings.load(env_file=None)


@pytest.fixture(scope="session")
def lake(lake_settings: Settings) -> LakeClient:
    client = LakeClient.from_settings(lake_settings)
    check_lake(client)
    return client


@pytest.fixture
def prefix(request: pytest.FixtureRequest) -> str:
    name = request.node.name.replace("[", "-").replace("]", "")
    return f"{RUN_PREFIX}{name}-{uuid.uuid4().hex[:8]}/"
