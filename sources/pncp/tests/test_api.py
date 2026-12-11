"""The PNCP listing walk against mocked responses."""

from collections.abc import Iterator
from typing import Any

import pytest
import respx
from lume_common.types import Partition
from lume_http import HttpClient, HttpStatusError
from lume_source_pncp.api import (
    BASE_URL,
    MAX_WALKS,
    MODALITIES_PATH,
    PAGE_SIZE,
    ListingChangedError,
    UnexpectedPayloadError,
    api_day,
    mask_natural_person,
    modality_ids,
    parse_control_number,
    read_array,
    read_array_if_present,
    walk_pages,
)
from lume_source_pncp.procurements import UPDATES_PATH, Procurements

MODALITIES = f"{BASE_URL}/{MODALITIES_PATH}"
UPDATES = f"{BASE_URL}/{UPDATES_PATH}"
PARTITION = Partition("pncp", "procurements", "2026-12-06")


class NoUpstream:
    def records(self, dataset: str, partition_key: str) -> Iterator[dict[str, Any]]:
        raise AssertionError(dataset, partition_key)


def page(
    records: list[dict[str, Any]], remaining: int, total: int | None = None
) -> dict[str, Any]:
    size = len(records) if total is None else total
    return {"data": records, "totalRegistros": size, "paginasRestantes": remaining}


def rows(tag: str, count: int = PAGE_SIZE) -> list[dict[str, Any]]:
    return [{"k": f"{tag}{index}"} for index in range(count)]


def walk(http: HttpClient) -> list[dict[str, Any]]:
    return list(walk_pages(http, UPDATES_PATH, {}, "k"))


def replies(*pages: dict[str, Any]) -> list[respx.MockResponse]:
    return [respx.MockResponse(200, json=body) for body in pages]


def fetch(http: HttpClient) -> list[dict[str, Any]]:
    return list(Procurements().fetch(PARTITION, http, NoUpstream()))


def test_api_day_is_compact() -> None:
    assert api_day(PARTITION) == "20261206"


def test_modality_ids_are_sorted(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=[{"id": 3}, {"id": 1}])
    assert modality_ids(http) == [1, 3]


@pytest.mark.parametrize(
    "payload",
    [{"id": 1}, [1], [{"nome": "x"}], [{"id": "1"}], [{"id": True}], [{"id": None}]],
)
def test_malformed_modality_list_is_an_error(
    payload: Any, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=payload)
    with pytest.raises(UnexpectedPayloadError):
        modality_ids(http)


def test_walk_follows_remaining_pages(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    first, second = rows("a"), rows("b", 3)
    total = len(first) + len(second)
    route = respx_mock.get(UPDATES)
    route.side_effect = replies(page(first, 1, total), page(second, 0, total))
    records = list(walk_pages(http, UPDATES_PATH, {"x": "1"}, "k"))
    assert records == first + second
    assert route.call_count == len(["page 1", "page 2"])
    params = route.calls.last.request.url.params
    assert (params["pagina"], params["tamanhoPagina"], params["x"]) == ("2", "50", "1")


def test_empty_listing_is_no_records(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(UPDATES).respond(204)
    assert walk(http) == []


@pytest.mark.parametrize(
    "payload",
    [
        [1],
        {"data": [], "totalRegistros": 0, "paginasRestantes": "0"},
        {"totalRegistros": 0, "paginasRestantes": 0},
        {"data": [], "paginasRestantes": 0},
    ],
)
def test_malformed_page_is_an_error(
    payload: Any, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(UPDATES).respond(200, json=payload)
    with pytest.raises(UnexpectedPayloadError):
        walk(http)


def test_walk_restarts_when_the_total_shrinks(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    first, second = rows("a"), rows("b", 2)
    respx_mock.get(UPDATES).side_effect = replies(
        page(first, 1, PAGE_SIZE + 3),
        page(second[1:], 0, PAGE_SIZE + 2),
        page(first, 1, PAGE_SIZE + 2),
        page(second, 0, PAGE_SIZE + 2),
    )
    assert walk(http) == first + first + second


def test_walk_restarts_when_a_later_page_is_empty(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    first, second = rows("a"), rows("b", 1)
    respx_mock.get(UPDATES).side_effect = [
        respx.MockResponse(200, json=page(first, 1, PAGE_SIZE + 1)),
        respx.MockResponse(204),
        *replies(page(first, 1, PAGE_SIZE + 1), page(second, 0, PAGE_SIZE + 1)),
    ]
    assert walk(http) == first + first + second


def test_walk_restarts_on_a_short_middle_page(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    short, full, last = rows("a", 3), rows("a"), rows("b", 1)
    total = PAGE_SIZE + 1
    respx_mock.get(UPDATES).side_effect = replies(
        page(short, 1, total), page(full, 1, total), page(last, 0, total)
    )
    assert walk(http) == full + last


def test_walk_restarts_when_a_key_repeats(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    first = rows("a")
    shifted = [first[-1], *rows("b", 1)]
    total = PAGE_SIZE + 2
    respx_mock.get(UPDATES).side_effect = replies(
        page(first, 1, total),
        page(shifted, 0, total),
        page(first, 1, total),
        page(rows("b", 2), 0, total),
    )
    assert walk(http) == first + first + rows("b", 2)


def test_walk_restarts_when_records_differ_from_the_total(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(UPDATES).side_effect = replies(
        page(rows("a", 2), 0, 3), page(rows("a", 3), 0, 3)
    )
    assert walk(http) == rows("a", 2) + rows("a", 3)


def test_walk_gives_up_when_the_listing_keeps_changing(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    bodies = [
        body
        for attempt in range(MAX_WALKS)
        for body in (
            page(rows("a"), 1, 100 + attempt * 2),
            page([], 0, 101 + attempt * 2),
        )
    ]
    respx_mock.get(UPDATES).side_effect = replies(*bodies)
    with pytest.raises(ListingChangedError):
        walk(http)


def test_fetch_yields_each_procurement_once(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=[{"id": 1}, {"id": 2}])
    first = {"numeroControlePNCP": "a", "modalidadeId": 1}
    second = {"numeroControlePNCP": "b", "modalidadeId": 2}
    respx_mock.get(UPDATES, params={"codigoModalidadeContratacao": "1"}).respond(
        200, json=page([first], 0)
    )
    respx_mock.get(UPDATES, params={"codigoModalidadeContratacao": "2"}).respond(
        200, json=page([second, first], 0)
    )
    assert fetch(http) == [first, second]


def test_fetch_keeps_a_record_skipped_by_drift(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(MODALITIES).respond(200, json=[{"id": 1}])
    first = [{"numeroControlePNCP": f"a{index}"} for index in range(PAGE_SIZE)]
    skipped, kept = {"numeroControlePNCP": "b"}, {"numeroControlePNCP": "c"}
    respx_mock.get(UPDATES).side_effect = replies(
        page(first, 1, PAGE_SIZE + 3),
        page([kept], 0, PAGE_SIZE + 2),
        page(first, 1, PAGE_SIZE + 2),
        page([skipped, kept], 0, PAGE_SIZE + 2),
    )
    assert fetch(http) == [*first, skipped, kept]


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


def test_array_reads_empty_bodies_and_lists(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(f"{BASE_URL}/empty").respond(204)
    respx_mock.get(f"{BASE_URL}/some").respond(200, json=[{"a": 1}])
    assert read_array(http, "empty") == []
    assert read_array(http, "some") == [{"a": 1}]


@pytest.mark.parametrize("payload", [{"a": 1}, [1], ["x"]])
def test_array_rejects_other_shapes(
    payload: Any, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(f"{BASE_URL}/odd").respond(200, json=payload)
    with pytest.raises(UnexpectedPayloadError):
        read_array(http, "odd")


def test_control_number_addresses_a_procurement() -> None:
    ref = parse_control_number("78509072000156-1-000095/2026")
    assert (ref.cnpj, ref.year, ref.sequence) == ("78509072000156", 2026, 95)
    assert ref.path == "pncp/v1/orgaos/78509072000156/compras/2026/95"


@pytest.mark.parametrize("value", [None, 7, "", "78509072000156-1-95", "x-1-2/2026"])
def test_malformed_control_number_is_an_error(value: object) -> None:
    with pytest.raises(UnexpectedPayloadError):
        parse_control_number(value)


def test_natural_persons_lose_identifier_and_name() -> None:
    person = {"tipo": "PF", "id": "12345678901", "name": "A B", "kept": 1}
    masked = mask_natural_person(person, "tipo", "id", "name")
    assert masked == {"tipo": "PF", "id": None, "name": None, "kept": 1}
    assert person["id"] == "12345678901"


def test_untyped_eleven_digit_identifier_is_masked() -> None:
    record = {"tipo": None, "id": "12345678901", "name": "A B"}
    assert mask_natural_person(record, "tipo", "id", "name")["id"] is None


def test_companies_are_kept() -> None:
    record = {"tipo": "PJ", "id": "12345678000199", "name": "ACME"}
    assert mask_natural_person(record, "tipo", "id", "name") is record


@pytest.mark.parametrize("kind", ["PF", "PE"])
def test_natural_person_kinds_are_masked(kind: str) -> None:
    record = {"tipo": kind, "id": "X1", "name": "A B"}
    masked = mask_natural_person(record, "tipo", "id", "name")
    assert (masked["id"], masked["name"]) == (None, None)


def test_punctuated_eleven_digit_identifier_is_masked() -> None:
    record = {"tipo": "PJ", "id": "123.456.789-01", "name": "A B"}
    assert mask_natural_person(record, "tipo", "id", "name")["id"] is None


def test_gone_status_is_an_empty_array(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(f"{BASE_URL}/gone").respond(404)
    assert read_array_if_present(http, "gone") == []


def test_other_status_is_raised(respx_mock: respx.MockRouter, http: HttpClient) -> None:
    respx_mock.get(f"{BASE_URL}/bad").respond(400)
    with pytest.raises(HttpStatusError):
        read_array_if_present(http, "bad")
