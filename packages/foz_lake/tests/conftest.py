"""Fixtures for lake tests, which run against a local MinIO only."""

import uuid
from collections.abc import Iterator

import pytest
from foz_common.settings import Settings
from foz_lake import LakeClient
from services import check_lake, require

RUN_PREFIX = f"tests/{uuid.uuid4().hex}/"


@pytest.fixture(scope="session")
def lake_settings() -> Iterator[Settings]:
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("FOZ_LAKE_ENDPOINT_URL", require("minio"))
        patch.setenv("FOZ_LAKE_BUCKET", "fozdata-lake")
        patch.setenv("FOZ_LAKE_ACCESS_KEY", "fozdata-dev")
        patch.setenv("FOZ_LAKE_SECRET_KEY", "fozdata-dev-secret")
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
