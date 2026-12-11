"""Fixtures for Receita CNPJ tests: no-sleep HTTP client, cassettes, zip builders."""

import importlib
import io
import zipfile
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from lume_common.types import Partition
from lume_http import HttpClient
from lume_source_receita_cnpj import source

vcr: Any = importlib.import_module("vcr")

CASSETTES = next(
    parent / "tests" / "cassettes" / "receita_cnpj"
    for parent in Path(__file__).resolve().parents
    if (parent / "tests" / "cassettes" / "receita_cnpj").is_dir()
)
SAMPLE_MONTH = "2026-11"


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
def sample(http: HttpClient, dataset: Callable[[str], Any]) -> Callable[[str], bytes]:
    def run(name: str) -> bytes:
        partition = Partition(source.name, name, SAMPLE_MONTH)
        cassette = CASSETTES / name / f"{SAMPLE_MONTH}.yaml"
        with vcr.VCR(record_mode="none").use_cassette(str(cassette)):
            return b"".join(dataset(name).download(partition, http))

    return run


@pytest.fixture
def make_archive() -> Callable[[dict[str, bytes]], bytes]:
    def build(files: dict[str, bytes]) -> bytes:
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_STORED) as archive:
            for name, data in files.items():
                archive.writestr(name, data)
        return buffer.getvalue()

    return build


@pytest.fixture
def make_shard() -> Callable[..., bytes]:
    def build(*members: tuple[str, bytes]) -> bytes:
        buffer = io.BytesIO()
        with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED) as archive:
            for name, data in members:
                archive.writestr(name, data)
        return buffer.getvalue()

    return build
