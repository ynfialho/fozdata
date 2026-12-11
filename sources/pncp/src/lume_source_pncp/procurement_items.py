"""PNCP ``procurement_items``: the items of each procurement of a day.

The partition is the day of its ``procurements`` partition: the items of every
procurement updated that day, read from the lake through the upstream reader,
never from the listing API. PNCP updates ``dataAtualizacaoGlobal`` of a
procurement when anything under it changes, items included, so a procurement
whose items changed reappears in a later day. Each item gains
``numeroControlePNCPCompra``, the control number of its procurement, which the
item payload does not carry.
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
    ProcurementRef,
    UnexpectedPayloadError,
    parse_control_number,
    read_array,
)
from lume_source_pncp.procurements import ID_FIELD, SOURCE, daily, pncp_today

PROCUREMENTS = "procurements"
PROCUREMENT_KEY = "numeroControlePNCPCompra"
ITEM_NUMBER = "numeroItem"


def procurement_items(
    http: HttpClient, ref: ProcurementRef
) -> Iterator[dict[str, Any]]:
    """Yield every item of one procurement, page by page, once per number."""
    seen: set[object] = set()
    number = 1
    while True:
        params = {"pagina": str(number), "tamanhoPagina": str(MAX_PAGE_SIZE)}
        page = read_array(http, f"{ref.path}/itens", params)
        for item in page:
            key = item.get(ITEM_NUMBER)
            if not isinstance(key, int):
                msg = f"item without {ITEM_NUMBER} in {ref.control_number}"
                raise UnexpectedPayloadError(msg)
            if key not in seen:
                seen.add(key)
                yield {**item, PROCUREMENT_KEY: ref.control_number}
        if len(page) < MAX_PAGE_SIZE:
            return
        number += 1


@dataclass(frozen=True)
class ProcurementItems:
    """Every item of the procurements updated on the partition day."""

    name: str = "procurement_items"
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    depends_on: Sequence[str] = (PROCUREMENTS,)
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
        """Yield the raw items of every procurement of the partition day."""
        for procurement in upstream.records(PROCUREMENTS, partition.key):
            ref = parse_control_number(procurement.get(ID_FIELD))
            yield from procurement_items(http, ref)

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError
