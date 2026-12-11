from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from typing import IO, Any

from lume_ingest.contract import HttpClient, HttpConfig, Partition, RawFormat

from lume_source_receita_cnpj.api import download_archive, month_keys, parse_archive

SOURCE = "receita_cnpj"
NAME_FIELDS = ("razao_social",)
PREFIX = "Empresas"
COLUMNS = (
    "cnpj_basico",
    "razao_social",
    "natureza_juridica",
    "qualificacao_responsavel",
    "capital_social",
    "porte",
    "ente_federativo_responsavel",
)


@dataclass(frozen=True)
class Companies:
    name: str = "companies"
    schema_version: int = 1
    raw_format: RawFormat = "file"
    depends_on: tuple[str, ...] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    def partitions(self, since: date, until: date) -> Iterable[Partition]:
        return [Partition(SOURCE, self.name, key) for key in month_keys(since, until)]

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: object
    ) -> Iterator[dict[str, Any]]:
        raise NotImplementedError

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        return download_archive(partition, http, PREFIX)

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        return parse_archive(raw, PREFIX, COLUMNS, NAME_FIELDS)
