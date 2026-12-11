"""The PNCP listing walk against mocked responses."""

from collections.abc import Iterator
from typing import Any

import pytest
import respx
from lume_common.types import Partition
from lume_http import HttpClient
from lume_source_pncp.api import (
    BASE_URL,
    MODALITIES_PATH,
    UnexpectedPayloadError,
    api_day,
    modality_ids,
    walk_pages,
)
from lume_source_pncp.procurements import UPDATES_PATH, Procurements

MODALITIES = f"{BASE_URL}/{MODALITIES_PATH}"
UPDATES = f"{BASE_URL}/{UPDATES_PATH}"
PARTITION = Partition("pncp", "procurements", "2026-12-06")


class NoUpstream:
    def records(self, dataset: str, partition_key: str) -> Iterator[dict[str, Any]]:
        raise AssertionError(dataset, partition_key)


def page(records: list[dict[str, Any]], remaining: int) -> dict[str, Any]:
    return {"data": records, "paginasRestantes": remaining}


def fetch(http: HttpClient) -> list[dict[str, Any]]:
    return list(Procurements().fetch(PARTITION, http, NoUpstream()))


def test_api_day_is_compact() -> None:
    assert api_day(PARTITION) == "20261206"


def test_modality_ids_are_sorted(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=[{"id": 3}, {"id": 1}])
    assert modality_ids(http) == [1, 3]


def test_modality_list_must_be_a_list(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json={"id": 1})
    with pytest.raises(UnexpectedPayloadError):
        modality_ids(http)


def test_walk_follows_remaining_pages(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    sent: list[Any] = []

    def respond(request: Any) -> respx.MockResponse:
        sent.append(request)
        number = len(sent)
        return respx.MockResponse(200, json=page([{"n": number}], 2 - number))

    respx_mock.get(UPDATES).mock(side_effect=respond)
    records = list(walk_pages(http, UPDATES_PATH, {"x": "1"}))
    assert records == [{"n": 1}, {"n": 2}]
    assert [request.url.params["pagina"] for request in sent] == ["1", "2"]
    assert {request.url.params["tamanhoPagina"] for request in sent} == {"50"}
    assert {request.url.params["x"] for request in sent} == {"1"}


def test_empty_listing_is_no_records(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(UPDATES).respond(204)
    assert list(walk_pages(http, UPDATES_PATH, {})) == []


@pytest.mark.parametrize(
    "payload", [[1], {"data": [], "paginasRestantes": "0"}, {"paginasRestantes": 0}]
)
def test_malformed_page_is_an_error(
    payload: Any, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(UPDATES).respond(200, json=payload)
    with pytest.raises(UnexpectedPayloadError):
        list(walk_pages(http, UPDATES_PATH, {}))


def test_fetch_yields_each_procurement_once(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=[{"id": 1}, {"id": 2}])
    first = {"numeroControlePNCP": "a", "modalidadeId": 1}
    second = {"numeroControlePNCP": "b", "modalidadeId": 2}
    respx_mock.get(UPDATES, params={"codigoModalidadeContratacao": "1"}).respond(
        200, json=page([first, first], 0)
    )
    respx_mock.get(UPDATES, params={"codigoModalidadeContratacao": "2"}).respond(
        200, json=page([second, first], 0)
    )
    assert fetch(http) == [first, second]


def test_fetch_sends_the_partition_day(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=[{"id": 6}])
    route = respx_mock.get(UPDATES).respond(204)
    assert fetch(http) == []
    params = route.calls.last.request.url.params
    assert params["dataInicial"] == params["dataFinal"] == "20261206"
    assert params["codigoModalidadeContratacao"] == "6"


@pytest.mark.parametrize("record", [{}, {"numeroControlePNCP": ""}])
def test_record_without_id_is_an_error(
    record: dict[str, Any], respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=[{"id": 1}])
    respx_mock.get(UPDATES).respond(200, json=page([record], 0))
    with pytest.raises(UnexpectedPayloadError):
        fetch(http)


def test_file_methods_are_not_used(http: HttpClient) -> None:
    dataset = Procurements()
    with pytest.raises(NotImplementedError):
        dataset.download(PARTITION, http)
    with pytest.raises(NotImplementedError):
        dataset.parse(None)  # type: ignore[arg-type]
