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
from typing import IO, Any, cast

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
    is_item_number,
    parse_control_number,
    read_array_if_present,
)
from lume_source_pncp.procurements import ID_FIELD, SOURCE, daily, pncp_today

PROCUREMENTS = "procurements"
PROCUREMENT_KEY = "numeroControlePNCPCompra"
ITEM_NUMBER = "numeroItem"
MAX_ITEM_PAGES = 100


def procurement_items(
    http: HttpClient, ref: ProcurementRef
) -> Iterator[dict[str, Any]]:
    """Yield every item of one procurement, page by page, once per number.

    The walk ends at an empty page, a page without a new item number, or a
    page shorter than requested; the endpoint honours page sizes up to at
    least 5,000 (probed live), so a short page is the last one. More than
    MAX_ITEM_PAGES pages raise, so a misbehaving endpoint cannot loop.
    A procurement whose items answer 404 or 410 has none.
    """
    seen: set[int] = set()
    for number in range(1, MAX_ITEM_PAGES + 1):
        params = {"pagina": str(number), "tamanhoPagina": str(MAX_PAGE_SIZE)}
        page = read_array_if_present(http, f"{ref.path}/itens", params)
        fresh = 0
        for item in page:
            key = item.get(ITEM_NUMBER)
            if not is_item_number(key):
                msg = f"item without {ITEM_NUMBER} in {ref.control_number}"
                raise UnexpectedPayloadError(msg)
            if key not in seen:
                seen.add(cast("int", key))
                fresh += 1
                yield {**item, PROCUREMENT_KEY: ref.control_number}
        if fresh == 0 or len(page) < MAX_PAGE_SIZE:
            return
    msg = f"{ref.control_number} items exceed {MAX_ITEM_PAGES} pages"
    raise UnexpectedPayloadError(msg)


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
