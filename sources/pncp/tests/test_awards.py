"""PNCP awards against the recorded cassette of 2026-12-06."""

import logging
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager
from datetime import date
from typing import Any

import pytest
import respx
from lume_common.types import Partition
from lume_http import HttpClient, HttpError, HttpStatusError
from lume_source_pncp.api import BASE_URL, UnexpectedPayloadError
from lume_source_pncp.awards import Awards
from lume_source_pncp.procurement_items import PROCUREMENT_KEY, ProcurementItems
from lume_source_pncp.procurements import Procurements

DAY = "2026-12-06"
FORBIDDEN = 403
AWARDS_ON_DAY = 73
PARTITION = Partition("pncp", "awards", DAY)
Replay = Callable[[str, str], AbstractContextManager[Any]]
CONTROL = "00394452000103-1-000007/2026"
RESULTS = f"{BASE_URL}/pncp/v1/orgaos/00394452000103/compras/2026/7/itens/3/resultados"


class FakeUpstream:
    def __init__(self, data: dict[str, list[dict[str, Any]]]) -> None:
        self.data = data
        self.reads: list[tuple[str, str]] = []

    def records(self, dataset: str, partition_key: str) -> Iterator[dict[str, Any]]:
        self.reads.append((dataset, partition_key))
        yield from self.data[dataset]


def item(number: int = 3, *, result: object = True) -> dict[str, Any]:
    return {PROCUREMENT_KEY: CONTROL, "numeroItem": number, "temResultado": result}


def fetch(http: HttpClient, *items: dict[str, Any]) -> list[dict[str, Any]]:
    upstream = FakeUpstream({"procurement_items": list(items)})
    return list(Awards().fetch(PARTITION, http, upstream))


def test_declares_the_items_as_its_upstream() -> None:
    assert Awards().depends_on == ("procurement_items",)
    assert Awards().lookback_days == 0


def test_partitions_stop_at_yesterday() -> None:
    dataset = Awards()
    partitions = dataset.partitions(
        date(2026, 12, 6), date(2026, 12, 20), date(2026, 12, 8)
    )
    assert [p.key for p in partitions] == ["2026-12-06", "2026-12-07"]
    assert {(p.source, p.dataset) for p in partitions} == {("pncp", "awards")}


def test_fetch_reads_the_results_of_awarded_items(
    http: HttpClient, replay: Replay
) -> None:
    fake = FakeUpstream({})
    with replay("procurements", DAY):
        procurements = list(
            Procurements().fetch(Partition("pncp", "procurements", DAY), http, fake)
        )
    with replay("procurement_items", DAY):
        items = list(
            ProcurementItems().fetch(
                Partition("pncp", "procurement_items", DAY),
                http,
                FakeUpstream({"procurements": procurements}),
            )
        )
    upstream = FakeUpstream({"procurement_items": items})
    with replay("awards", DAY):
        awards = list(Awards().fetch(PARTITION, http, upstream))
    assert upstream.reads == [("procurement_items", DAY)]
    awarded = {
        (i[PROCUREMENT_KEY], i["numeroItem"]) for i in items if i["temResultado"]
    }
    assert len(awards) == AWARDS_ON_DAY
    keys = {
        (a[PROCUREMENT_KEY], a["numeroItem"], a["sequencialResultado"]) for a in awards
    }
    assert len(keys) == len(awards)
    assert {key[:2] for key in keys} <= awarded
    assert all("valorTotalHomologado" in award for award in awards)


def test_items_without_results_are_not_requested(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    route = respx_mock.get(RESULTS).respond(200, json=[{"sequencialResultado": 1}])
    awards = fetch(http, item(1, result=False), item(2, result=None), item(3))
    assert awards == [
        {"sequencialResultado": 1, PROCUREMENT_KEY: CONTROL, "numeroItem": 3}
    ]
    assert route.call_count == 1


def test_item_without_results_body_is_no_records(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(RESULTS).respond(204)
    assert fetch(http, item()) == []


def test_repeated_results_are_dropped(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    body = [{"sequencialResultado": 1}, {"sequencialResultado": 1}]
    respx_mock.get(RESULTS).respond(200, json=body)
    assert len(fetch(http, item())) == 1


def test_natural_persons_are_masked(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    body = [
        {
            "sequencialResultado": 1,
            "tipoPessoa": "PF",
            "niFornecedor": "12345678901",
            "nomeRazaoSocialFornecedor": "A B",
        },
        {
            "sequencialResultado": 2,
            "tipoPessoa": "PJ",
            "niFornecedor": "12345678000199",
            "nomeRazaoSocialFornecedor": "ACME",
        },
    ]
    respx_mock.get(RESULTS).respond(200, json=body)
    person, company = fetch(http, item())
    assert (person["niFornecedor"], person["nomeRazaoSocialFornecedor"]) == (None, None)
    assert company["niFornecedor"] == "12345678000199"


@pytest.mark.parametrize(
    "bad",
    [
        {PROCUREMENT_KEY: "nope", "numeroItem": 1, "temResultado": True},
        {PROCUREMENT_KEY: CONTROL, "numeroItem": "1", "temResultado": True},
        {PROCUREMENT_KEY: CONTROL, "temResultado": True},
    ],
)
def test_malformed_awarded_item_is_an_error(
    bad: dict[str, Any], http: HttpClient
) -> None:
    with pytest.raises(UnexpectedPayloadError):
        fetch(http, bad)


@pytest.mark.parametrize("status", [404, 410])
def test_gone_statuses_are_no_records(
    status: int, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    route = respx_mock.get(RESULTS).respond(status)
    assert fetch(http, item()) == []
    assert route.call_count == 1


def test_one_forbidden_item_does_not_fail_the_day(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    forbidden = respx_mock.get(RESULTS).respond(403)
    other = RESULTS.replace("/itens/3/", "/itens/4/")
    gone = RESULTS.replace("/itens/3/", "/itens/5/")
    respx_mock.get(other).respond(200, json=[{"sequencialResultado": 1}])
    respx_mock.get(gone).respond(404)
    with caplog.at_level(logging.WARNING):
        awards = fetch(http, item(3), item(4), item(5))
    assert awards == [
        {"sequencialResultado": 1, PROCUREMENT_KEY: CONTROL, "numeroItem": 4}
    ]
    assert forbidden.call_count == 1
    messages = [r.getMessage() for r in caplog.records]
    assert any("skipped 2 items" in m and "{403: 1, 404: 1}" in m for m in messages)


def test_a_day_where_every_item_is_forbidden_fails(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    respx_mock.get(RESULTS).respond(403)
    respx_mock.get(RESULTS.replace("/itens/3/", "/itens/4/")).respond(403)
    with caplog.at_level(logging.WARNING), pytest.raises(HttpStatusError) as raised:
        fetch(http, item(3), item(4))
    assert raised.value.status == FORBIDDEN
    assert not [r for r in caplog.records if "skipped" in r.getMessage()]


def test_forbidden_and_gone_items_without_any_answer_do_not_fail(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(RESULTS).respond(403)
    respx_mock.get(RESULTS.replace("/itens/3/", "/itens/4/")).respond(404)
    assert fetch(http, item(3), item(4)) == []


def test_an_empty_answer_counts_as_an_answered_item(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(RESULTS).respond(403)
    respx_mock.get(RESULTS.replace("/itens/3/", "/itens/4/")).respond(204)
    assert fetch(http, item(3), item(4)) == []


def test_no_warning_when_nothing_is_skipped(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    respx_mock.get(RESULTS).respond(200, json=[{"sequencialResultado": 1}])
    with caplog.at_level(logging.WARNING):
        fetch(http, item())
    assert not [r for r in caplog.records if "skipped" in r.getMessage()]


@pytest.mark.parametrize("status", [429, 500])
def test_other_errors_still_fail(
    status: int, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(RESULTS).respond(status)
    with pytest.raises(HttpError):
        fetch(http, item())


def test_payload_keys_are_kept_when_they_agree(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    body = [{"sequencialResultado": 1, PROCUREMENT_KEY: CONTROL, "numeroItem": 3}]
    respx_mock.get(RESULTS).respond(200, json=body)
    assert fetch(http, item()) == body


@pytest.mark.parametrize(
    "body",
    [
        {"sequencialResultado": 1, PROCUREMENT_KEY: "other"},
        {"sequencialResultado": 1, "numeroItem": 4},
    ],
)
def test_payload_keys_that_disagree_are_an_error(
    body: dict[str, Any], respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(RESULTS).respond(200, json=[body])
    with pytest.raises(UnexpectedPayloadError):
        fetch(http, item())


def test_boolean_item_number_is_an_error(http: HttpClient) -> None:
    with pytest.raises(UnexpectedPayloadError):
        fetch(
            http, {PROCUREMENT_KEY: CONTROL, "numeroItem": True, "temResultado": True}
        )
