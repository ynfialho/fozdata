"""Test lake helpers: MinIO connection and a key-prefixing wrapper."""

import os
import uuid
from collections.abc import Callable, Iterable, Sequence
from typing import IO
from urllib.parse import urlparse

import pytest
from botocore.exceptions import BotoCoreError
from foz_bronze.parquet import BronzeParquet
from foz_common.settings import Settings
from foz_lake import LakeClient

LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1"})


def minio_settings(monkeypatch: pytest.MonkeyPatch) -> Settings:
    endpoint = os.environ.get("FOZ_LAKE_ENDPOINT_URL") or "http://localhost:9000"
    if urlparse(endpoint).hostname not in LOCAL_HOSTS:
        pytest.fail(f"lake tests only run against a local MinIO, not {endpoint}")
    monkeypatch.setenv("FOZ_LAKE_ENDPOINT_URL", endpoint)
    monkeypatch.setenv("FOZ_LAKE_BUCKET", "lumescope-lake")
    monkeypatch.setenv("FOZ_LAKE_ACCESS_KEY", "lumescope-dev")
    monkeypatch.setenv("FOZ_LAKE_SECRET_KEY", "lumescope-dev-secret")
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

    def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
        self.inner.put_stream(self.prefix + key, chunks)

    def get_bytes(self, key: str) -> bytes:
        return self.inner.get_bytes(self.prefix + key)

    def open_stream(self, key: str) -> IO[bytes]:
        return self.inner.open_stream(self.prefix + key)

    def list(self, prefix: str) -> Sequence[str]:
        found = self.inner.list(self.prefix + prefix)
        return [key.removeprefix(self.prefix) for key in found]


def prefixed_parquet(lake: PrefixedLake) -> BronzeParquet:
    """Return a bronze Parquet store on the local MinIO under ``lake``'s prefix."""
    with pytest.MonkeyPatch.context() as patch:
        settings = minio_settings(patch)
    return BronzeParquet.from_settings(settings, lake.prefix)


class LakeDownError(Exception):
    """Raised by FaultyLake to simulate a lake outage."""


class FaultyLake(PrefixedLake):
    """A prefixed lake that raises on the operations ``broken`` selects."""

    def __init__(self, lake: PrefixedLake, broken: Callable[[str, str], bool]) -> None:
        super().__init__(lake.inner, lake.prefix)
        self.broken = broken

    def check(self, operation: str, key: str) -> None:
        if self.broken(operation, key):
            msg = f"{operation} {key}"
            raise LakeDownError(msg)

    def put_bytes(self, key: str, data: bytes) -> None:
        self.check("put", key)
        super().put_bytes(key, data)

    def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
        self.check("put", key)
        super().put_stream(key, chunks)

    def get_bytes(self, key: str) -> bytes:
        self.check("get", key)
        return super().get_bytes(key)

    def open_stream(self, key: str) -> IO[bytes]:
        self.check("get", key)
        return super().open_stream(key)

    def list(self, prefix: str) -> Sequence[str]:
        self.check("list", prefix)
        return super().list(prefix)
