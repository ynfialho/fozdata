"""A fake source, registered only in tests through a synthetic entry point.

``source`` is what the entry point ``fake = "fake_source:source"`` loads. Tests
that need other shapes build their own FakeSource from the dataset classes.
"""

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import date, timedelta
from typing import IO, Any

from lume_ingest.contract import (
    Dataset,
    HttpClient,
    HttpConfig,
    Partition,
    RawFormat,
    UpstreamReader,
)

HTTP = HttpConfig(base_url="https://fake.invalid", requests_per_second=1000.0)
CSV_HEADER = b"id,value\n"


def daily(source: str, dataset: str, since: date, until: date) -> list[Partition]:
    days = (until - since).days + 1
    return [
        Partition(source, dataset, (since + timedelta(days=n)).isoformat())
        for n in range(days)
    ]


class SimulatedFailureError(Exception):
    """Raised by RowsDataset when told to fail mid-run."""


@dataclass
class RowsDataset:
    """NDJSON dataset yielding ``rows`` records per partition.

    With ``fail_after`` set, fetch raises after that many records.
    """

    name: str
    source: str = "fake"
    rows: int = 3
    fail_after: int | None = None
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    depends_on: Sequence[str] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None
    fetched: list[str] = field(default_factory=list[str])

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        return daily(self.source, self.name, since, until)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        self.fetched.append(partition.key)
        for index in range(self.rows):
            if index == self.fail_after:
                msg = f"failed after {index} records"
                raise SimulatedFailureError(msg)
            yield {"id": index, "day": partition.key}

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        raise NotImplementedError


@dataclass(frozen=True)
class DerivedDataset:
    """NDJSON dataset that reads ``upstream`` records and doubles their id."""

    name: str
    upstream_name: str
    source: str = "fake"
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    @property
    def depends_on(self) -> Sequence[str]:
        return (self.upstream_name,)

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        return daily(self.source, self.name, since, until)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        for record in upstream.records(self.upstream_name, partition.key):
            yield {"id": record["id"] * 2, "from": self.upstream_name}

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        raise NotImplementedError


@dataclass(frozen=True)
class CsvFileDataset:
    """File dataset: downloads a small CSV in chunks and parses it into rows."""

    name: str
    source: str = "fake"
    rows: int = 4
    schema_version: int = 1
    raw_format: RawFormat = "file"
    depends_on: Sequence[str] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        return daily(self.source, self.name, since, until)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        raise NotImplementedError

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        yield CSV_HEADER
        for index in range(self.rows):
            yield f"{index},{partition.key}-{index}\n".encode()

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        header = raw.readline().decode().strip().split(",")
        for line in raw:
            yield dict(zip(header, line.decode().strip().split(","), strict=True))


@dataclass(frozen=True)
class HttpDataset:
    """NDJSON dataset that GETs ``/items?day=<key>`` and yields its items."""

    name: str
    source: str = "fake"
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    depends_on: Sequence[str] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        return daily(self.source, self.name, since, until)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        body = http.get_json("/items", {"day": partition.key})
        yield from body["items"]

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        raise NotImplementedError


@dataclass(frozen=True)
class ListDataset:
    """NDJSON dataset yielding the same given records for every partition."""

    name: str
    records: Sequence[dict[str, Any]]
    source: str = "fake"
    schema_version: int = 1
    raw_format: RawFormat = "ndjson"
    depends_on: Sequence[str] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        return daily(self.source, self.name, since, until)

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        yield from self.records

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        raise NotImplementedError

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        raise NotImplementedError


@dataclass(frozen=True)
class FakeSource:
    name: str
    datasets: Sequence[Dataset]
    http_config: HttpConfig = HTTP
    timezone: str | None = None


def make_source(name: str = "fake") -> FakeSource:
    """Return the default fake source: rows, a dependent and a file dataset."""
    return FakeSource(
        name,
        (
            DerivedDataset("doubled", upstream_name="rows", source=name),
            RowsDataset("rows", source=name),
            CsvFileDataset("files", source=name),
        ),
    )


source = make_source()
