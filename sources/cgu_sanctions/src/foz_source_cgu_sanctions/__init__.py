from dataclasses import dataclass

from foz_ingest.contract import Dataset, HttpConfig

from foz_source_cgu_sanctions.api import build_http_config
from foz_source_cgu_sanctions.ceis import Ceis
from foz_source_cgu_sanctions.cnep import Cnep


@dataclass(frozen=True)
class CguSanctions:
    name: str
    http_config: HttpConfig
    datasets: tuple[Dataset, ...]
    timezone: str | None = "America/Sao_Paulo"


source = CguSanctions("cgu_sanctions", build_http_config(), (Ceis(), Cnep()))
