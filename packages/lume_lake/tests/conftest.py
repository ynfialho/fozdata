"""Fixtures for lake tests, which run against a local MinIO."""

import os
import uuid

import pytest
from botocore.exceptions import BotoCoreError
from lume_common.settings import Settings
from lume_lake import LakeClient


def lake_settings() -> Settings:
    os.environ.setdefault("LUME_LAKE_ACCESS_KEY", "lumescope-dev")
    os.environ.setdefault("LUME_LAKE_SECRET_KEY", "lumescope-dev-secret")
    return Settings.load(env_file=None)


@pytest.fixture(scope="session")
def lake() -> LakeClient:
    client = LakeClient.from_settings(lake_settings())
    try:
        client.exists("healthcheck")
    except BotoCoreError as error:
        message = f"MinIO is unreachable (run docker compose up -d): {error}"
        if os.environ.get("CI") == "true":
            pytest.fail(message)
        pytest.skip(message)
    return client


@pytest.fixture
def prefix() -> str:
    return f"tests/{uuid.uuid4().hex}/"
