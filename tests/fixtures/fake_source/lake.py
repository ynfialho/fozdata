"""Test lake helpers: MinIO connection and a key-prefixing wrapper."""

import os
import uuid
from collections.abc import Sequence
from urllib.parse import urlparse

import pytest
from botocore.exceptions import BotoCoreError
from lume_common.settings import Settings
from lume_lake import LakeClient

LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1"})


def minio_settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    endpoint = os.environ.get("LUME_LAKE_ENDPOINT_URL") or "http://localhost:9000"
    if urlparse(endpoint).hostname not in LOCAL_HOSTS:
        pytest.fail(f"lake tests only run against a local MinIO, not {endpoint}")
    monkeypatch.setenv("LUME_LAKE_ENDPOINT_URL", endpoint)
    monkeypatch.setenv("LUME_LAKE_BUCKET", "lumescope-lake")
    monkeypatch.setenv("LUME_LAKE_ACCESS_KEY", "lumescope-dev")
    monkeypatch.setenv("LUME_LAKE_SECRET_KEY", "lumescope-dev-secret")
    return Settings.load(env_file=None)


def connect_minio(settings: Settings) -> LakeClient:
    """Return a client for the local MinIO; skip, or fail in CI, if it is down."""
    client = LakeClient.from_settings(settings)
    try:
        client.exists("healthcheck")
    except BotoCoreError as error:
        message = f"MinIO is unreachable (run docker compose up -d): {error}"
        if os.environ.get("CI") == "true":
            pytest.fail(message)
        pytest.skip(message)
    return client


class PrefixedLake:
    """Puts every key of a lake under a unique prefix, so tests never collide."""

    def __init__(self, lake: LakeClient, prefix: str | None = None) -> None:
        self.inner = lake
        self.prefix = prefix or f"tests/ingest/{uuid.uuid4().hex}/"

    def put_bytes(self, key: str, data: bytes) -> None:
        self.inner.put_bytes(self.prefix + key, data)

    def get_bytes(self, key: str) -> bytes:
        return self.inner.get_bytes(self.prefix + key)

    def list(self, prefix: str) -> Sequence[str]:
        found = self.inner.list(self.prefix + prefix)
        return [key.removeprefix(self.prefix) for key in found]
