"""PNCP ``awards``: the results of each item of the procurements of a day.

PNCP serves results per item, so the partition reads the day's
``procurement_items`` partition from the lake through the upstream reader and
asks for the results of every item that has them (``temResultado``), never the
listing API. That partition covers the same procurements as the day's
``procurements`` partition. An item whose results answer 403, 404 or 410 is
skipped without a retry and counted per status; the partition logs the counts
when it ends. Any other error fails the partition. A supplier that is a natural
person has its identifier and name set to null before the record is stored.
"""

import logging
from collections import Counter
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import date
from typing import IO, Any

from lume_http import HttpStatusError
from lume_ingest.contract import (
    HttpClient,
    HttpConfig,
    Partition,
    RawFormat,
    UpstreamReader,
)

from lume_source_pncp.api import (
    UnexpectedPayloadError,
    is_item_number,
    mask_natural_person,
    parse_control_number,
    read_array,
)
from lume_source_pncp.procurement_items import (
    ITEM_NUMBER,
    PROCUREMENT_KEY,
)
from lume_source_pncp.procurements import SOURCE, closed_days

logger = logging.getLogger(__name__)

SKIPPED_STATUSES = frozenset({403, 404, 410})
ITEMS = "procurement_items"
HAS_RESULT = "temResultado"
RESULT_NUMBER = "sequencialResultado"


def agreed(result: dict[str, Any], key: str, expected: object) -> object:
    """Return the request's ``expected`` value unless the payload disagrees."""
    found = result.get(key)
    if found is not None and found != expected:
        msg = f"result {key} {found!r} differs from the requested {expected!r}"
        raise UnexpectedPayloadError(msg)
    return expected


@dataclass(frozen=True)
class Awards:
    """Every result of every awarded item, one record per supplier result."""

    name: str = "awards"
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    depends_on: Sequence[str] = (ITEMS,)
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> list[Partition]:
        """Return one partition per closed day, never today or later."""
        return closed_days(SOURCE, self.name, since, until, today)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        """Yield the raw results of every item that has them."""
        skipped: Counter[int] = Counter()
        try:
            for item in upstream.records(ITEMS, partition.key):
                if item.get(HAS_RESULT) is not True:
                    continue
                ref = parse_control_number(item.get(PROCUREMENT_KEY))
                number = item.get(ITEM_NUMBER)
                if not is_item_number(number):
                    msg = f"item without {ITEM_NUMBER} in {ref.control_number}"
                    raise UnexpectedPayloadError(msg)
                try:
                    results = read_array(http, f"{ref.path}/itens/{number}/resultados")
                except HttpStatusError as error:
                    if error.status not in SKIPPED_STATUSES:
                        raise
                    skipped[error.status] += 1
                    continue
                seen: set[object] = set()
                for result in results:
                    key = result.get(RESULT_NUMBER)
                    if key in seen:
                        continue
                    seen.add(key)
                    masked = mask_natural_person(
                        result,
                        "tipoPessoa",
                        "niFornecedor",
                        "nomeRazaoSocialFornecedor",
                    )
                    yield {
                        **masked,
                        PROCUREMENT_KEY: agreed(
                            masked, PROCUREMENT_KEY, ref.control_number
                        ),
                        ITEM_NUMBER: agreed(masked, ITEM_NUMBER, number),
                    }
        finally:
            if skipped:
                logger.warning(
                    "awards %s skipped %d items without results by HTTP status: %s",
                    partition.key,
                    skipped.total(),
                    dict(sorted(skipped.items())),
                )

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        """Not used: this dataset is NDJSON."""
        raise NotImplementedError
