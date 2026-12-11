"""PNCP procurement items against the recorded cassette of 2026-12-06."""

import itertools
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager
from datetime import date
from typing import Any, cast

import pytest
import respx
from lume_common.types import Partition
from lume_http import HttpClient, HttpStatusError
from lume_source_pncp.api import BASE_URL, MAX_PAGE_SIZE, UnexpectedPayloadError
from lume_source_pncp.procurement_items import (
    MAX_ITEM_PAGES,
    PROCUREMENT_KEY,
    ProcurementItems,
)
from lume_source_pncp.procurements import ID_FIELD, Procurements

DAY = "2026-12-06"
ITEMS_ON_DAY = 419
PAGES_READ = 2
PARTITION = Partition("pncp", "procurement_items", DAY)
Replay = Callable[[str, str], AbstractContextManager[Any]]
CONTROL = "00394452000103-1-000007/2026"
ITEMS = f"{BASE_URL}/pncp/v1/orgaos/00394452000103/compras/2026/7/itens"


class FakeUpstream:
    def __init__(self, data: dict[str, list[dict[str, Any]]]) -> None:
        self.data = data
        self.reads: list[tuple[str, str]] = []

    def records(self, dataset: str, partition_key: str) -> Iterator[dict[str, Any]]:
        self.reads.append((dataset, partition_key))
        yield from self.data[dataset]


def procurements_of_day(http: HttpClient, replay: Replay) -> list[dict[str, Any]]:
    partition = Partition("pncp", "procurements", DAY)
    with replay("procurements", DAY):
        return list(Procurements().fetch(partition, http, FakeUpstream({})))


def only() -> FakeUpstream:
    return FakeUpstream({"procurements": [{ID_FIELD: CONTROL}]})


def fetch(http: HttpClient, upstream: FakeUpstream) -> list[dict[str, Any]]:
    return list(ProcurementItems().fetch(PARTITION, http, upstream))


def test_declares_procurements_as_its_upstream() -> None:
    dataset = ProcurementItems()
    assert dataset.depends_on == ("procurements",)
    assert dataset.lookback_days == 0


def test_partitions_stop_at_yesterday() -> None:
    dataset = ProcurementItems()
    partitions = dataset.partitions(
        date(2026, 12, 6), date(2026, 12, 20), date(2026, 12, 8)
    )
    assert [p.key for p in partitions] == ["2026-12-06", "2026-12-07"]
    assert {(p.source, p.dataset) for p in partitions} == {
        ("pncp", "procurement_items")
    }


def test_fetch_reads_every_procurement_of_the_day(
    http: HttpClient, replay: Replay
) -> None:
    procurements = procurements_of_day(http, replay)
    upstream = FakeUpstream({"procurements": procurements})
    with replay("procurement_items", DAY):
        items = fetch(http, upstream)
    assert upstream.reads == [("procurements", DAY)]
    assert len(items) == ITEMS_ON_DAY
    keys = {(item[PROCUREMENT_KEY], item["numeroItem"]) for item in items}
    assert len(keys) == len(items)
    assert {item[PROCUREMENT_KEY] for item in items} <= {
        record[ID_FIELD] for record in procurements
    }
    assert all("descricao" in item and "temResultado" in item for item in items)


def test_items_carry_their_procurement(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(ITEMS).respond(200, json=[{"numeroItem": 1}, {"numeroItem": 2}])
    items = fetch(http, only())
    assert items == [
        {"numeroItem": 1, PROCUREMENT_KEY: CONTROL},
        {"numeroItem": 2, PROCUREMENT_KEY: CONTROL},
    ]


def test_empty_items_are_no_records(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(ITEMS).respond(204)
    assert fetch(http, only()) == []


def test_full_pages_are_followed_and_repeats_dropped(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    first = [{"numeroItem": number} for number in range(1, MAX_PAGE_SIZE + 1)]
    second = [{"numeroItem": MAX_PAGE_SIZE}, {"numeroItem": MAX_PAGE_SIZE + 1}]
    route = respx_mock.get(ITEMS)
    route.side_effect = [
        respx.MockResponse(200, json=first),
        respx.MockResponse(200, json=second),
    ]
    items = fetch(http, only())
    assert [item["numeroItem"] for item in items] == list(range(1, MAX_PAGE_SIZE + 2))
    calls = cast("list[Any]", list(route.calls))
    params = [call.request.url.params for call in calls]
    assert [p["pagina"] for p in params] == ["1", "2"]
    assert params[0]["tamanhoPagina"] == str(MAX_PAGE_SIZE)


@pytest.mark.parametrize("payload", [[{"descricao": "x"}], [{"numeroItem": "1"}]])
def test_item_without_a_number_is_an_error(
    payload: Any, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(ITEMS).respond(200, json=payload)
    with pytest.raises(UnexpectedPayloadError):
        fetch(http, only())


def test_procurement_without_a_control_number_is_an_error(http: HttpClient) -> None:
    upstream = FakeUpstream({"procurements": [{"other": 1}]})
    with pytest.raises(UnexpectedPayloadError):
        fetch(http, upstream)


def test_walk_stops_at_a_page_without_new_items(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    full = [{"numeroItem": number} for number in range(1, MAX_PAGE_SIZE + 1)]
    route = respx_mock.get(ITEMS)
    route.side_effect = [
        respx.MockResponse(200, json=full),
        respx.MockResponse(200, json=full),
    ]
    assert len(fetch(http, only())) == MAX_PAGE_SIZE
    assert route.call_count == PAGES_READ


def test_walk_stops_at_an_empty_page(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    full = [{"numeroItem": number} for number in range(1, MAX_PAGE_SIZE + 1)]
    route = respx_mock.get(ITEMS)
    route.side_effect = [respx.MockResponse(200, json=full), respx.MockResponse(204)]
    assert len(fetch(http, only())) == MAX_PAGE_SIZE
    assert route.call_count == PAGES_READ


def test_walk_has_a_page_cap(respx_mock: respx.MockRouter, http: HttpClient) -> None:
    def page(request: object) -> respx.MockResponse:
        del request
        start = next(counter) * MAX_PAGE_SIZE
        return respx.MockResponse(
            200, json=[{"numeroItem": start + n} for n in range(MAX_PAGE_SIZE)]
        )

    counter = itertools.count()
    route = respx_mock.get(ITEMS)
    route.side_effect = page
    with pytest.raises(UnexpectedPayloadError, match="pages"):
        fetch(http, only())
    assert route.call_count == MAX_ITEM_PAGES


@pytest.mark.parametrize("status", [404, 410])
def test_gone_procurement_has_no_items(
    status: int, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(ITEMS).respond(status)
    assert fetch(http, only()) == []


def test_other_errors_still_fail(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(ITEMS).respond(403)
    with pytest.raises(HttpStatusError):
        fetch(http, only())


def test_boolean_item_number_is_an_error(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(ITEMS).respond(200, json=[{"numeroItem": True}])
    with pytest.raises(UnexpectedPayloadError):
        fetch(http, only())
