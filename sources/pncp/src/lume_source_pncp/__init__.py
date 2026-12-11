"""PNCP source: public procurement published in the Portal Nacional."""

from collections.abc import Sequence
from dataclasses import dataclass

from lume_ingest.contract import Dataset, HttpConfig

from lume_source_pncp.api import HTTP
from lume_source_pncp.awards import Awards
from lume_source_pncp.contracts import Contracts
from lume_source_pncp.procurement_items import ProcurementItems
from lume_source_pncp.procurements import Procurements

__all__ = ["PncpSource", "source"]


@dataclass(frozen=True)
class PncpSource:
    """The PNCP source and its datasets."""

    name: str
    http_config: HttpConfig
    datasets: Sequence[Dataset]
    timezone: str | None = "America/Sao_Paulo"


source = PncpSource(
    name="pncp",
    http_config=HTTP,
    datasets=(Procurements(), ProcurementItems(), Awards(), Contracts()),
)
