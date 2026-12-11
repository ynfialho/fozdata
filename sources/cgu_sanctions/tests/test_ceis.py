"""CEIS against the synthetic cassette of 2026-12-10."""

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import date
from typing import Any

import pytest
from lume_common.types import Partition
from lume_http import HttpClient
from lume_ingest.registry import load_sources
from lume_source_cgu_sanctions.api import is_legal_entity

DAY = "2026-12-10"
RECORDS = 52
Replay = Callable[[str, str], AbstractContextManager[Any]]
Dataset = Callable[[str], Any]


def test_source_is_registered() -> None:
    sources = load_sources()
    assert [d.name for d in sources["cgu_sanctions"].datasets] == ["ceis", "cnep"]


def test_partition_is_the_download_day(dataset: Dataset) -> None:
    partitions = list(dataset("ceis").partitions(date(2026, 12, 1), date(2026, 12, 10)))
    assert partitions == [Partition("cgu_sanctions", "ceis", DAY)]


def test_fetch_walks_every_page(
    dataset: Dataset, http: HttpClient, replay: Replay
) -> None:
    with replay("ceis", DAY):
        records = list(
            dataset("ceis").fetch(Partition("cgu_sanctions", "ceis", DAY), http, None)
        )
    assert len(records) == RECORDS
    assert len({r["id"] for r in records}) == RECORDS
    assert all(is_legal_entity(r) for r in records)
    assert all("valorMulta" not in r for r in records)


def test_file_methods_are_not_implemented(dataset: Dataset) -> None:
    with pytest.raises(NotImplementedError):
        dataset("ceis").download(None, None)
    with pytest.raises(NotImplementedError):
        dataset("ceis").parse(None)
