from dataclasses import dataclass

from lume_ingest.contract import Dataset, HttpConfig

from lume_source_receita_cnpj.api import HTTP_CONFIG
from lume_source_receita_cnpj.companies import Companies
from lume_source_receita_cnpj.establishments import Establishments


@dataclass(frozen=True)
class ReceitaCnpj:
    name: str
    http_config: HttpConfig
    datasets: tuple[Dataset, ...]
    timezone: str | None = "America/Sao_Paulo"


source = ReceitaCnpj("receita_cnpj", HTTP_CONFIG, (Companies(), Establishments()))
