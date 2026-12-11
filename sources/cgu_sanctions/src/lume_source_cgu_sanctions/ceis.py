from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from datetime import date
from typing import IO, Any

from lume_ingest.contract import HttpClient, HttpConfig, Partition, RawFormat

from lume_source_cgu_sanctions.api import snapshot_partitions, walk

SOURCE = "cgu_sanctions"
PATH = "/api-de-dados/ceis"


@dataclass(frozen=True)
class Ceis:
    name: str = "ceis"
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    depends_on: tuple[str, ...] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        """Return the snapshot of ``today`` when in range: the listing is current."""
        return snapshot_partitions(SOURCE, self.name, since, until, today)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: object
    ) -> Iterator[dict[str, Any]]:
        return walk(http, PATH)

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        raise NotImplementedError
