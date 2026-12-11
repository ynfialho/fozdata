"""CNEP against the synthetic cassette of 2026-12-10."""

from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import date
from typing import Any

import pytest
from lume_common.types import Partition
from lume_http import HttpClient

DAY = "2026-12-10"
RECORDS = 40
Replay = Callable[[str, str], AbstractContextManager[Any]]
Dataset = Callable[[str], Any]


def test_partition_is_the_download_day(dataset: Dataset) -> None:
    partitions = list(
        dataset("cnep").partitions(date(2026, 12, 10), date(2026, 12, 10))
    )
    assert partitions == [Partition("cgu_sanctions", "cnep", DAY)]


def test_fetch_walks_every_page(
    dataset: Dataset, http: HttpClient, replay: Replay
) -> None:
    with replay("cnep", DAY):
        records = list(
            dataset("cnep").fetch(Partition("cgu_sanctions", "cnep", DAY), http, None)
        )
    assert len(records) == RECORDS
    assert len({r["id"] for r in records}) == RECORDS
    assert all(r["valorMulta"] for r in records)


def test_file_methods_are_not_implemented(dataset: Dataset) -> None:
    with pytest.raises(NotImplementedError):
        dataset("cnep").download(None, None)
    with pytest.raises(NotImplementedError):
        dataset("cnep").parse(None)
