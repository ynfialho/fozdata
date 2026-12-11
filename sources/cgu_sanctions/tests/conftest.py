"""Fixtures for CGU tests: no-sleep HTTP client, cassette replay, record builders."""

import importlib
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager
from pathlib import Path
from typing import Any

import pytest
from lume_http import HttpClient
from lume_source_cgu_sanctions import source

vcr: Any = importlib.import_module("vcr")

CASSETTES = next(
    parent / "tests" / "cassettes" / "cgu_sanctions"
    for parent in Path(__file__).resolve().parents
    if (parent / "tests" / "cassettes" / "cgu_sanctions").is_dir()
)
COMPANY_CODE = "11.222.333/0001-81"
PERSON_CODE = "***.456.789-**"


def no_sleep(_: float) -> None:
    return None


@pytest.fixture
def http() -> Iterator[HttpClient]:
    with HttpClient(source.http_config, sleep=no_sleep) as client:
        yield client


@pytest.fixture
def dataset() -> Callable[[str], Any]:
    def find(name: str) -> Any:
        return next(d for d in source.datasets if d.name == name)

    return find


@pytest.fixture
def replay() -> Callable[[str, str], AbstractContextManager[Any]]:
    player = vcr.VCR(record_mode="none")

    def play(name: str, key: str) -> AbstractContextManager[Any]:
        return player.use_cassette(str(CASSETTES / name / f"{key}.yaml"))

    return play


@pytest.fixture
def make_record() -> Callable[..., dict[str, Any]]:
    def build(record_id: int, code: str = COMPANY_CODE, **extra: Any) -> dict[str, Any]:
        return {
            "id": record_id,
            "sancionado": {"nome": "ACME", "codigoFormatado": code},
            **extra,
        }

    return build
