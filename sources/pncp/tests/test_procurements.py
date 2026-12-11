"""PNCP procurements against the recorded cassette of 2026-12-06."""

from collections import Counter
from collections.abc import Callable
from contextlib import AbstractContextManager
from datetime import UTC, date, datetime, timedelta
from typing import Any

from lume_common.types import Partition
from lume_http import HttpClient
from lume_ingest.registry import load_sources, validate_source
from lume_source_pncp import source
from lume_source_pncp.api import PAGE_SIZE
from lume_source_pncp.procurements import ID_FIELD, Procurements, pncp_today

DAY = "2026-12-06"
RECORDS_ON_DAY = 61
PAGED_MODALITY = 8
CNPJ_DIGITS = 14
Replay = Callable[[str, str], AbstractContextManager[Any]]


class NoUpstream:
    def records(self, dataset: str, partition_key: str) -> Any:
        raise AssertionError(dataset, partition_key)


def fetch_day(http: HttpClient, replay: Replay) -> list[dict[str, Any]]:
    partition = Partition("pncp", "procurements", DAY)
    with replay("procurements", DAY):
        return list(Procurements().fetch(partition, http, NoUpstream()))


def test_source_is_registered_through_its_entry_point() -> None:
    sources = load_sources()
    assert sources["pncp"] is source
    validate_source(source)
    assert [dataset.name for dataset in source.datasets] == [
        "procurements",
        "procurement_items",
        "awards",
        "contracts",
    ]


def fixed_today(day: date) -> Procurements:
    return Procurements(today=lambda: day)


def test_partitions_are_days() -> None:
    dataset = fixed_today(date(2026, 12, 11))
    partitions = dataset.partitions(date(2026, 12, 5), date(2026, 12, 7))
    assert [p.key for p in partitions] == ["2026-12-05", "2026-12-06", "2026-12-07"]
    assert {(p.source, p.dataset) for p in partitions} == {("pncp", "procurements")}


def test_partitions_stop_at_yesterday() -> None:
    dataset = fixed_today(date(2026, 12, 11))
    partitions = dataset.partitions(date(2026, 12, 9), date(2026, 12, 20))
    assert [p.key for p in partitions] == ["2026-12-09", "2026-12-10"]
    assert dataset.partitions(date(2026, 12, 11), date(2026, 12, 11)) == []


def test_today_is_brasilia_time() -> None:
    today = pncp_today()
    utc = datetime.now(UTC).date()
    assert utc - timedelta(days=1) <= today <= utc


def test_fetch_walks_every_modality_and_page(http: HttpClient, replay: Replay) -> None:
    records = fetch_day(http, replay)
    assert len(records) == RECORDS_ON_DAY
    assert len({record[ID_FIELD] for record in records}) == RECORDS_ON_DAY
    per_modality = Counter(record["modalidadeId"] for record in records)
    assert per_modality[PAGED_MODALITY] > PAGE_SIZE
    assert all(r["dataAtualizacaoGlobal"].startswith(DAY) for r in records)


def test_records_keep_the_raw_buyer(http: HttpClient, replay: Replay) -> None:
    records = fetch_day(http, replay)
    assert all(
        len(record["orgaoEntidade"]["cnpj"]) == CNPJ_DIGITS for record in records
    )
