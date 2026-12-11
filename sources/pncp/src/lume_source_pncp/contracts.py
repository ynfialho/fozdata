"""PNCP ``contracts``: contracts by day of last update.

The partition is the day of ``dataAtualizacaoGlobal``, as in ``procurements``:
a contract rectified later moves to the day of the rectification, so walking
each closed day once yields the latest state and needs no lookback. Contracts
have their own listing, filtered by update date, not tied to the
procurements. Suppliers and subcontractors that are natural persons have
their identifier and name set to null before the record is stored.
"""

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import IO, Any

from lume_ingest.contract import (
    HttpClient,
    HttpConfig,
    Partition,
    RawFormat,
    UpstreamReader,
)

from lume_source_pncp.api import (
    MAX_PAGE_SIZE,
    UnexpectedPayloadError,
    api_day,
    mask_natural_person,
    walk_pages,
)
from lume_source_pncp.procurements import ID_FIELD, SOURCE, daily, pncp_today

UPDATES_PATH = "consulta/v1/contratos/atualizacao"


@dataclass(frozen=True)
class Contracts:
    """Every contract updated on the partition day, one record each."""

    name: str = "contracts"
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    depends_on: Sequence[str] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None
    today: Callable[[], date] = field(default=pncp_today, repr=False)

    def partitions(self, since: date, until: date) -> list[Partition]:
        """Return one partition per closed day, never today or later."""
        last = min(until, self.today() - timedelta(days=1))
        return daily(SOURCE, self.name, since, last)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        """Yield the raw contracts of the day, once per control number."""
        day = api_day(partition)
        params = {"dataInicial": day, "dataFinal": day}
        seen: set[str] = set()
        for record in walk_pages(http, UPDATES_PATH, params, ID_FIELD, MAX_PAGE_SIZE):
            key = record.get(ID_FIELD)
            if not isinstance(key, str) or not key:
                msg = f"record without {ID_FIELD} in {partition.key}"
                raise UnexpectedPayloadError(msg)
            if key in seen:
                continue
            seen.add(key)
            person = mask_natural_person(
                record, "tipoPessoa", "niFornecedor", "nomeRazaoSocialFornecedor"
            )
            yield mask_natural_person(
                person,
                "tipoPessoaSubContratada",
                "niFornecedorSubContratado",
                "nomeFornecedorSubContratado",
            )

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError
