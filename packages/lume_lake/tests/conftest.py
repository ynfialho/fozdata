"""Fixtures for lake tests, which run against a local MinIO only."""

import os
import uuid
from collections.abc import Iterator
from urllib.parse import urlparse

import pytest
from botocore.exceptions import BotoCoreError
from lume_common.settings import Settings
from lume_lake import LakeClient

LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1"})
RUN_PREFIX = f"tests/{uuid.uuid4().hex}/"


@pytest.fixture(scope="session")
def lake_settings() -> Iterator[Settings]:
    endpoint = os.environ.get("LUME_LAKE_ENDPOINT_URL") or "http://localhost:9000"
    if urlparse(endpoint).hostname not in LOCAL_HOSTS:
        pytest.fail(f"lake tests only run against a local MinIO, not {endpoint}")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("LUME_LAKE_ENDPOINT_URL", endpoint)
        patch.setenv("LUME_LAKE_BUCKET", "lumescope-lake")
        patch.setenv("LUME_LAKE_ACCESS_KEY", "lumescope-dev")
        patch.setenv("LUME_LAKE_SECRET_KEY", "lumescope-dev-secret")
        yield Settings.load(env_file=None)


@pytest.fixture(scope="session")
def lake(lake_settings: Settings) -> LakeClient:
    client = LakeClient.from_settings(lake_settings)
    try:
        client.exists("healthcheck")
    except BotoCoreError as error:
        message = f"MinIO is unreachable (run docker compose up -d): {error}"
        if os.environ.get("CI") == "true":
            pytest.fail(message)
        pytest.skip(message)
    return client


@pytest.fixture
def prefix(request: pytest.FixtureRequest) -> str:
    name = request.node.name.replace("[", "-").replace("]", "")
    return f"{RUN_PREFIX}{name}-{uuid.uuid4().hex[:8]}/"
