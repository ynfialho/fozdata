"""Helpers: month keys, shard names and the archive request."""

import json
from datetime import date

import respx
from lume_common.types import Partition
from lume_http import HttpClient
from lume_source_receita_cnpj.api import (
    SHARD_COUNT,
    download_archive,
    month_keys,
    shard_names,
)

HOST = "https://arquivos.receitafederal.gov.br"


def test_month_keys_single_month() -> None:
    assert month_keys(date(2026, 11, 1), date(2026, 11, 30)) == ["2026-11"]


def test_month_keys_cross_year() -> None:
    assert month_keys(date(2026, 12, 31), date(2027, 1, 1)) == ["2026-12", "2027-01"]


def test_shard_names() -> None:
    names = shard_names("Empresas")
    assert len(names) == SHARD_COUNT
    assert names[0] == "Empresas0.zip"
    assert names[-1] == "Empresas9.zip"


def test_download_requests_the_month_archive(
    respx_mock: respx.MockRouter, http: HttpClient
) -> None:
    route = respx_mock.get(url__startswith=f"{HOST}/public.php/dav/files/").respond(
        200, content=b"PK"
    )
    partition = Partition("receita_cnpj", "companies", "2026-11")
    assert b"".join(download_archive(partition, http, "Empresas")) == b"PK"
    request = route.calls.last.request
    assert request.url.path.endswith("/2026-11/")
    assert request.url.params["accept"] == "zip"
    assert json.loads(request.url.params["files"]) == shard_names("Empresas")
