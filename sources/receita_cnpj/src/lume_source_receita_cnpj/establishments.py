from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from typing import IO, Any

from lume_ingest.contract import HttpClient, HttpConfig, Partition, RawFormat

from lume_source_receita_cnpj.api import (
    download_archive,
    month_partitions,
    parse_archive,
)

SOURCE = "receita_cnpj"
NAME_FIELDS = ("nome_fantasia",)
PREFIX = "Estabelecimentos"
COLUMNS = (
    "cnpj_basico",
    "cnpj_ordem",
    "cnpj_dv",
    "identificador_matriz_filial",
    "nome_fantasia",
    "situacao_cadastral",
    "data_situacao_cadastral",
    "motivo_situacao_cadastral",
    "nome_cidade_exterior",
    "pais",
    "data_inicio_atividade",
    "cnae_fiscal_principal",
    "cnae_fiscal_secundaria",
    "tipo_logradouro",
    "logradouro",
    "numero",
    "complemento",
    "bairro",
    "cep",
    "uf",
    "municipio",
    "ddd_1",
    "telefone_1",
    "ddd_2",
    "telefone_2",
    "ddd_fax",
    "fax",
    "correio_eletronico",
    "situacao_especial",
    "data_situacao_especial",
)


@dataclass(frozen=True)
class Establishments:
    name: str = "establishments"
    schema_version: int = 1
    raw_format: RawFormat = "file"
    depends_on: tuple[str, ...] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        return month_partitions(SOURCE, self.name, since, until, today)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: object
    ) -> Iterator[dict[str, Any]]:
        raise NotImplementedError

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        return download_archive(partition, http, PREFIX)

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        return parse_archive(raw, PREFIX, COLUMNS, NAME_FIELDS)
