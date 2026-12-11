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


def test_partition_is_the_clock_day(dataset: Dataset) -> None:
    ceis = dataset("ceis")
    since, until = date(2026, 12, 1), date(2026, 12, 10)
    assert list(ceis.partitions(since, until, date(2026, 12, 10))) == [
        Partition("cgu_sanctions", "ceis", DAY)
    ]
    assert list(ceis.partitions(since, until, date(2026, 12, 5))) == [
        Partition("cgu_sanctions", "ceis", "2026-12-05")
    ]


def test_a_past_range_has_no_partition(dataset: Dataset) -> None:
    ceis = dataset("ceis")
    assert (
        list(ceis.partitions(date(2026, 12, 1), date(2026, 12, 9), date(2026, 12, 10)))
        == []
    )
    assert (
        list(
            ceis.partitions(date(2026, 12, 11), date(2026, 12, 12), date(2026, 12, 10))
        )
        == []
    )


def test_without_a_clock_every_day_is_listed(dataset: Dataset) -> None:
    partitions = list(dataset("ceis").partitions(date(2026, 12, 9), date(2026, 12, 10)))
    assert [p.key for p in partitions] == ["2026-12-09", DAY]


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
