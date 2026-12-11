"""PNCP contracts against the recorded cassette of 2026-12-06."""

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager
from datetime import date
from typing import Any, cast

import pytest
import respx
from lume_common.types import Partition
from lume_http import HttpClient
from lume_source_pncp.api import BASE_URL, MAX_PAGE_SIZE, UnexpectedPayloadError
from lume_source_pncp.contracts import UPDATES_PATH, Contracts
from lume_source_pncp.procurements import ID_FIELD

DAY = "2026-12-06"
CONTRACTS_ON_DAY = 115
PARTITION = Partition("pncp", "contracts", DAY)
UPDATES = f"{BASE_URL}/{UPDATES_PATH}"
Replay = Callable[[str, str], AbstractContextManager[Any]]


class NoUpstream:
    def records(self, dataset: str, partition_key: str) -> Iterator[dict[str, Any]]:
        raise AssertionError(dataset, partition_key)


def fetch(http: HttpClient) -> list[dict[str, Any]]:
    return list(Contracts().fetch(PARTITION, http, NoUpstream()))


def envelope(records: list[dict[str, Any]]) -> dict[str, Any]:
    return {"data": records, "totalRegistros": len(records), "paginasRestantes": 0}


def test_has_its_own_listing() -> None:
    assert Contracts().depends_on == ()
    assert Contracts().lookback_days == 0


def test_partitions_stop_at_yesterday() -> None:
    dataset = Contracts()
    partitions = dataset.partitions(
        date(2026, 12, 6), date(2026, 12, 20), date(2026, 12, 8)
    )
    assert [p.key for p in partitions] == ["2026-12-06", "2026-12-07"]
    assert {(p.source, p.dataset) for p in partitions} == {("pncp", "contracts")}


def test_fetch_reads_the_day_of_the_cassette(http: HttpClient, replay: Replay) -> None:
    with replay("contracts", DAY):
        contracts = fetch(http)
    assert len(contracts) == CONTRACTS_ON_DAY
    assert len({c[ID_FIELD] for c in contracts}) == len(contracts)
    assert all(c["dataAtualizacaoGlobal"].startswith(DAY) for c in contracts)
    types = {c["tipoPessoa"] for c in contracts}
    assert "PJ" in types
    people = [c for c in contracts if c["tipoPessoa"] == "PF"]
    assert all(c["niFornecedor"] is None for c in people)
    assert all(c["nomeRazaoSocialFornecedor"] is None for c in people)


def test_fetch_asks_for_the_day_in_big_pages(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    route = respx_mock.get(UPDATES).respond(200, json=envelope([{ID_FIELD: "a"}]))
    assert fetch(http) == [{ID_FIELD: "a"}]
    params = cast("list[Any]", list(route.calls))[0].request.url.params
    assert params["dataInicial"] == params["dataFinal"] == "20261206"
    assert params["tamanhoPagina"] == str(MAX_PAGE_SIZE)


def test_empty_listing_is_no_records(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(UPDATES).respond(204)
    assert fetch(http) == []


def test_people_are_masked(respx_mock: respx.MockRouter, http: HttpClient) -> None:
    person = {
        ID_FIELD: "a",
        "tipoPessoa": "PF",
        "niFornecedor": "12345678901",
        "nomeRazaoSocialFornecedor": "A B",
        "tipoPessoaSubContratada": "PF",
        "niFornecedorSubContratado": "10987654321",
        "nomeFornecedorSubContratado": "C D",
    }
    respx_mock.get(UPDATES).respond(200, json=envelope([person]))
    (record,) = fetch(http)
    assert record["niFornecedor"] is None
    assert record["nomeRazaoSocialFornecedor"] is None
    assert record["niFornecedorSubContratado"] is None
    assert record["nomeFornecedorSubContratado"] is None


@pytest.mark.parametrize("bad", [{"x": 1}, {ID_FIELD: ""}, {ID_FIELD: 7}])
def test_contract_without_a_control_number_is_an_error(
    bad: dict[str, Any], respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(UPDATES).respond(200, json=envelope([bad]))
    with pytest.raises(UnexpectedPayloadError):
        fetch(http)
