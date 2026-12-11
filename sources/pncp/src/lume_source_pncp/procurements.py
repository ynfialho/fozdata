"""PNCP ``procurements``: contratacoes by day of last update, all modalities.

The partition is the day of ``dataAtualizacaoGlobal``, the last change to the
procurement or anything under it. A procurement rectified later leaves its
old day and appears in the day of the rectification, so walking every day
once, after the day is over, yields the latest state of every procurement
and needs no lookback. Only closed days are partitions: ``partitions`` stops
at yesterday in Brasilia time, because later updates of an open day would
stay in it unread. Repeats across days are resolved by natural key in silver.
"""

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import IO, Any
from zoneinfo import ZoneInfo

from lume_ingest.contract import (
    HttpClient,
    HttpConfig,
    Partition,
    RawFormat,
    UpstreamReader,
)

from lume_source_pncp.api import (
    UnexpectedPayloadError,
    api_day,
    modality_ids,
    walk_pages,
)

SOURCE = "pncp"
UPDATES_PATH = "consulta/v1/contratacoes/atualizacao"
ID_FIELD = "numeroControlePNCP"
PNCP_TIMEZONE = ZoneInfo("America/Sao_Paulo")


def pncp_today() -> date:
    """Return the current date in the timezone PNCP dates are written in."""
    return datetime.now(UTC).astimezone(PNCP_TIMEZONE).date()


def daily(source: str, dataset: str, since: date, until: date) -> list[Partition]:
    """Return one partition per day from since to until, inclusive."""
    days = (until - since).days + 1
    return [
        Partition(source, dataset, (since + timedelta(days=offset)).isoformat())
        for offset in range(days)
    ]


@dataclass(frozen=True)
class Procurements:
    """Every procurement updated on the partition day, one record each."""

    name: str = "procurements"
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
        """Yield the raw records of every modality and page, once per id."""
        day = api_day(partition)
        seen: set[str] = set()
        for modality in modality_ids(http):
            params = {
                "dataInicial": day,
                "dataFinal": day,
                "codigoModalidadeContratacao": str(modality),
            }
            for record in walk_pages(http, UPDATES_PATH, params, ID_FIELD):
                key = record.get(ID_FIELD)
                if not isinstance(key, str) or not key:
                    msg = f"record without {ID_FIELD} in {partition.key}"
                    raise UnexpectedPayloadError(msg)
                if key not in seen:
                    seen.add(key)
                    yield record

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError
