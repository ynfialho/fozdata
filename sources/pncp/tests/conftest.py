"""Fixtures for PNCP tests: an HTTP client that never sleeps, and cassettes."""

import importlib
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any

import pytest
from lume_http import HttpClient
from lume_source_pncp import source

vcr: Any = importlib.import_module("vcr")
CASSETTES = next(
    parent / "tests" / "cassettes" / "pncp"
    for parent in Path(__file__).resolve().parents
    if (parent / "tests" / "cassettes" / "pncp").is_dir()
)


def no_sleep(_: float) -> None:
    return None


@pytest.fixture
def http() -> Iterator[HttpClient]:
    with HttpClient(source.http_config, sleep=no_sleep) as client:
        yield client


@pytest.fixture
def replay() -> Callable[[str, str], AbstractContextManager[Any]]:
    player = vcr.VCR(record_mode="none")

    def play(dataset: str, key: str) -> AbstractContextManager[Any]:
        return player.use_cassette(str(CASSETTES / dataset / f"{key}.yaml"))

    return play
