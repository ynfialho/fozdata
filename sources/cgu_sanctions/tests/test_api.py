"""Helpers: key header, page reading, legal-entity filter, person scrubbing."""

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import respx
from lume_http import HttpClient, HttpStatusError
from lume_source_cgu_sanctions.api import (
    KEY_HEADER,
    CguConfigError,
    CguFormatError,
    build_http_config,
    is_legal_entity,
    is_natural_person,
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


def test_key_defaults_to_empty(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("LUME_CGU_API_KEY", raising=False)
    monkeypatch.chdir(tmp_path)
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
    assert is_legal_entity(make_record(1, "  11222333000181 "))
    assert is_legal_entity(make_record(1, "AB123456000190"))
    assert not is_legal_entity(make_record(1, "123.456.789-01"))
    assert not is_legal_entity(make_record(1, "12345678901"))


@pytest.mark.parametrize(
    "code",
    [
        "",
        "N/A",
        "12.345",
        "1234567",
        "123456789",
        "AB1234567",
        "1234567890123",
        "123456789012",
    ],
)
def test_unrecognised_code_is_neither_company_nor_person(
    make_record: Maker, code: str
) -> None:
    record = make_record(1, code)
    assert not is_legal_entity(record)
    assert not is_natural_person(record)


@pytest.mark.parametrize("status", [401, 403])
def test_rejected_key_is_a_configuration_error(
    status: int, respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(URL).respond(status)
    with pytest.raises(CguConfigError, match="LUME_CGU_API_KEY"):
        read_page(http, "/api-de-dados/ceis", 1)


def test_other_http_errors_pass_through(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    respx_mock.get(URL).respond(404)
    with pytest.raises(HttpStatusError):
        read_page(http, "/api-de-dados/ceis", 1)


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
    respx_mock: respx.MockRouter,
    http: HttpClient,
    make_record: Maker,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("lume_source_cgu_sanctions.api.MAX_PAGES", 3)
    counter = iter(range(1, 10))

    def reply(_: Any) -> Any:
        return respx.MockResponse(200, json=[make_record(next(counter))])

    respx_mock.get(URL).mock(side_effect=reply)
    with pytest.raises(CguFormatError, match="more than"):
        list(walk(http, "/api-de-dados/ceis"))


def test_padded_company_codes_are_companies(make_record: Maker) -> None:
    assert is_legal_entity(make_record(1, "0000001000136"))
    assert is_legal_entity(make_record(1, "000001000136"))
    assert is_legal_entity(make_record(1, "ab.123.456/0001-90"))
    assert is_legal_entity(make_record(1, "ab123456000190"))
    assert not is_legal_entity(make_record(1, "0000001000137"))


def serve(respx_mock: respx.MockRouter, pages: dict[str, list[dict[str, Any]]]) -> None:
    def reply(request: Any) -> Any:
        return respx.MockResponse(200, json=pages[request.url.params["pagina"]])

    respx_mock.get(URL).mock(side_effect=reply)


def crowd(make_record: Maker, start: int, count: int) -> list[dict[str, Any]]:
    return [make_record(n) for n in range(start, start + count)]


def test_walk_drops_unrecognised_codes_and_warns_with_the_count(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    make_record: Maker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    serve(
        respx_mock,
        {
            "1": [
                make_record(1),
                make_record(2, "1234567"),
                make_record(3, "123456789"),
                *crowd(make_record, 100, 900),
            ],
            "2": [
                make_record(4, ""),
                make_record(5, "AB1234"),
                make_record(6, PERSON_CODE),
                make_record(2, "1234567"),
                make_record(7, "1234567890123"),
                make_record(8, "0000001000136"),
            ],
            "3": [],
        },
    )
    with caplog.at_level("WARNING"):
        ids = [r["id"] for r in walk(http, "/api-de-dados/ceis")]
    assert ids[:1] == [1]
    assert ids.count(8) == 1
    assert ids.count(7) == 0
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert warnings == [
        "/api-de-dados/ceis dropped 5 records with an unrecognised sancionado code"
    ]
    assert "1234567" not in caplog.text


def test_walk_stays_quiet_without_unrecognised_codes(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    make_record: Maker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    serve(respx_mock, {"1": [make_record(1), make_record(2, PERSON_CODE)], "2": []})
    with caplog.at_level("WARNING"):
        assert len(list(walk(http, "/api-de-dados/ceis"))) == 1
    assert not caplog.records


def test_walk_tolerates_up_to_the_limit(
    respx_mock: respx.MockRouter, http: HttpClient, make_record: Maker
) -> None:
    serve(
        respx_mock,
        {"1": [*crowd(make_record, 1, 99), make_record(500, "1234567")], "2": []},
    )
    ids = [r["id"] for r in walk(http, "/api-de-dados/ceis")]
    assert ids == list(range(1, 100))


def test_walk_fails_above_the_limit_after_warning(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    make_record: Maker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    serve(
        respx_mock,
        {
            "1": [
                *crowd(make_record, 1, 98),
                make_record(500, "1234567"),
                make_record(501, "7654321"),
            ],
            "2": [],
        },
    )
    with (
        caplog.at_level("WARNING"),
        pytest.raises(CguFormatError, match="unrecognised"),
    ):
        list(walk(http, "/api-de-dados/ceis"))
    assert "dropped 2 records" in caplog.text


def test_walk_warns_when_it_fails_midway(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    make_record: Maker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def reply(request: Any) -> Any:
        if request.url.params["pagina"] == "1":
            return respx.MockResponse(200, json=[make_record(1), make_record(2, "123")])
        return respx.MockResponse(200, text="not json")

    respx_mock.get(URL).mock(side_effect=reply)
    with caplog.at_level("WARNING"), pytest.raises(CguFormatError, match="not JSON"):
        list(walk(http, "/api-de-dados/ceis"))
    assert "dropped 1 records" in caplog.text


def test_walk_warns_when_closed_early(
    respx_mock: respx.MockRouter,
    http: HttpClient,
    make_record: Maker,
    caplog: pytest.LogCaptureFixture,
) -> None:
    serve(respx_mock, {"1": [make_record(2, "123"), make_record(1)], "2": []})
    with caplog.at_level("WARNING"):
        first = next(walk(http, "/api-de-dados/ceis"))
    assert first["id"] == 1
    assert "dropped 1 records" in caplog.text
