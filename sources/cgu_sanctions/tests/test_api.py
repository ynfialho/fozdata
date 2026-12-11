"""Helpers: key header, page reading, legal-entity filter, person scrubbing."""

from collections.abc import Callable
from typing import Any

import pytest
import respx
from lume_http import HttpClient
from lume_source_cgu_sanctions.api import (
    KEY_HEADER,
    MAX_PAGES,
    CguFormatError,
    build_http_config,
    is_legal_entity,
    read_page,
    scrub,
    walk,
)
from lume_source_cgu_sanctions.settings import CguSettings

COMPANY_CODE = "11.222.333/0001-81"
PERSON_CODE = "***.456.789-**"
URL = "https://api.portaldatransparencia.gov.br/api-de-dados/ceis"
Maker = Callable[..., dict[str, Any]]


def test_key_is_sent_in_its_header(respx_mock: respx.MockRouter) -> None:
    settings = CguSettings.model_validate({"LUME_CGU_API_KEY": "k-123"})
    route = respx_mock.get(URL).respond(200, json=[])
    with HttpClient(build_http_config(settings)) as client:
        assert read_page(client, "/api-de-dados/ceis", 1) == []
    assert route.calls.last.request.headers[KEY_HEADER] == "k-123"
    assert route.calls.last.request.url.params["pagina"] == "1"


def test_key_defaults_to_empty() -> None:
    assert CguSettings.model_validate({}).api_key.get_secret_value() == ""


def test_key_is_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LUME_CGU_API_KEY", "from-env")
    assert CguSettings().api_key.get_secret_value() == "from-env"


def test_key_never_appears_in_repr() -> None:
    settings = CguSettings.model_validate({"LUME_CGU_API_KEY": "k-123"})
    assert "k-123" not in repr(settings)


def test_empty_body_is_no_records(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(URL).respond(204)
    assert read_page(http, "/api-de-dados/ceis", 1) == []


@pytest.mark.parametrize("body", [b"not json", b'{"id": 1}', b"[1]"])
def test_malformed_payloads_raise(
    body: bytes, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(URL).respond(200, content=body)
    with pytest.raises(CguFormatError):
        read_page(http, "/api-de-dados/ceis", 1)


@pytest.mark.parametrize(
    "record",
    [
        {"sancionado": {"codigoFormatado": COMPANY_CODE}},
        {"id": "1", "sancionado": {"codigoFormatado": COMPANY_CODE}},
        {"id": 1},
        {"id": 1, "sancionado": {"nome": "x"}},
    ],
)
def test_record_without_documented_fields_raises(
    record: dict[str, Any], respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(URL).respond(200, json=[record])
    with pytest.raises(CguFormatError):
        read_page(http, "/api-de-dados/ceis", 1)


def test_legal_entity_detection(make_record: Maker) -> None:
    assert is_legal_entity(make_record(1))
    assert is_legal_entity(make_record(1, "AB.123.456/0001-90"))
    assert not is_legal_entity(make_record(1, PERSON_CODE))
    assert not is_legal_entity(make_record(1, "123.456.789-01"))


def test_scrub_keeps_only_company_fields() -> None:
    record = {
        "id": 1,
        "pessoa": {"id": 5, "nome": "ACME", "extra": "x", "numeroInscricaoSocial": "1"},
    }
    assert scrub(record) == {"id": 1, "pessoa": {"id": 5, "nome": "ACME"}}


def test_scrub_without_person_is_identity() -> None:
    assert scrub({"id": 1}) == {"id": 1}
    assert scrub({"id": 1, "pessoa": None}) == {"id": 1, "pessoa": None}


def test_walk_drops_repeats_and_natural_persons(
    respx_mock: respx.MockRouter, http: HttpClient, make_record: Maker
) -> None:
    pages = {
        "1": [make_record(1), make_record(2, PERSON_CODE)],
        "2": [make_record(1), make_record(3)],
        "3": [],
    }

    def reply(request: Any) -> Any:
        return respx.MockResponse(200, json=pages[request.url.params["pagina"]])

    respx_mock.get(URL).mock(side_effect=reply)
    assert [r["id"] for r in walk(http, "/api-de-dados/ceis")] == [1, 3]


def test_walk_stops_at_the_page_limit(
    respx_mock: respx.MockRouter, http: HttpClient, make_record: Maker
) -> None:
    counter = iter(range(1, MAX_PAGES + 2))

    def reply(_: Any) -> Any:
        return respx.MockResponse(200, json=[make_record(next(counter))])

    respx_mock.get(URL).mock(side_effect=reply)
    with pytest.raises(CguFormatError, match="more than"):
        list(walk(http, "/api-de-dados/ceis"))
