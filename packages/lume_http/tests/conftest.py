"""Fixtures for lume_http tests: deterministic time and VCR settings."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from lume_http import HttpClient, HttpConfig

CASSETTES = next(
    parent / "tests" / "cassettes" / "lume_http"
    for parent in Path(__file__).resolve().parents
    if (parent / "tests" / "cassettes" / "lume_http").is_dir()
)
REDACTED = "REDACTED"
FILTERED_HEADERS = (
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
    "chave-api-dados",
)
FILTERED_QUERY_PARAMETERS = (
    "api_key",
    "apikey",
    "key",
    "token",
    "access_token",
    "client_secret",
    "password",
)
NOW = datetime(2026, 1, 1, tzinfo=UTC)


class FakeTime:
    """A clock whose sleep advances it instantly and records every pause."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds

    def wall(self) -> datetime:
        return NOW


@pytest.fixture
def fake_time() -> FakeTime:
    return FakeTime()


@pytest.fixture
def make_client(fake_time: FakeTime) -> Any:
    def build(config: HttpConfig, jitter: float = 0.0) -> HttpClient:
        return HttpClient(
            config,
            sleep=fake_time.sleep,
            clock=fake_time.clock,
            jitter=lambda: jitter,
            now=fake_time.wall,
        )

    return build


@pytest.fixture(scope="module")
def vcr_config() -> dict[str, Any]:
    return {
        "filter_headers": [(name, REDACTED) for name in FILTERED_HEADERS],
        "filter_query_parameters": [
            (name, REDACTED) for name in FILTERED_QUERY_PARAMETERS
        ],
        "record_mode": "none",
    }


@pytest.fixture(scope="module")
def vcr_cassette_dir() -> str:
    return str(CASSETTES)
