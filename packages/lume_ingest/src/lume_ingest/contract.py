"""The source contract: the only part of lume_ingest a source may import.

A source lists partitions and produces records or files. Writing to the lake,
skipping finished work, loading and verifying belong to the core.

Members are declared as read-only properties, so plain attributes, class
attributes and frozen dataclass fields all satisfy the protocols.
"""

from collections.abc import Iterable, Iterator, Sequence
from datetime import date
from typing import IO, Any, Literal, Protocol

from lume_common.types import Partition
from lume_http import HttpClient, HttpConfig

RawFormat = Literal["ndjson", "file"]

__all__ = [
    "Dataset",
    "HttpClient",
    "HttpConfig",
    "Partition",
    "RawFormat",
    "Source",
    "UpstreamReader",
]


class UpstreamReader(Protocol):
    """Reads the records of a complete upstream partition from the lake."""

    def records(self, dataset: str, partition_key: str) -> Iterator[dict[str, Any]]:
        """Yield the records of ``dataset`` at ``partition_key``, same source."""
        ...


class Dataset(Protocol):
    """One dataset of a source.

    ``raw_format="ndjson"`` datasets implement ``fetch``; ``raw_format="file"``
    datasets implement ``download`` and ``parse`` instead. The unused methods
    may raise NotImplementedError. ``depends_on`` names datasets of the same
    source whose partition with the same key must be complete first.
    ``lookback_days`` makes the runner redo recent partitions even when
    complete. ``http_config``, when set, replaces the source's.
    """

    @property
    def name(self) -> str:
        """Snake_case English name, unique within the source."""
        ...

    @property
    def schema_version(self) -> int:
        """Positive version of the raw record shape; part of every lake key."""
        ...

    @property
    def raw_format(self) -> RawFormat:
        """How the raw data is stored: NDJSON records or the original file."""
        ...

    @property
    def depends_on(self) -> Sequence[str]:
        """Datasets of the same source this one reads through UpstreamReader."""
        ...

    @property
    def lookback_days(self) -> int:
        """How many days before today are redone on every run, even if complete."""
        ...

    @property
    def http_config(self) -> HttpConfig | None:
        """HTTP settings replacing the source's, or None to use the source's."""
        ...

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        """Return the partitions of the inclusive range since..until.

        With ``today``, only those that can be fetched on that day: a source
        never reads the system date, the core passes its clock here. Without
        it, every partition the range covers, as readers of the lake need.
        """
        ...

    def fetch(
        self, partition: Partition, http: HttpClient, upstream: UpstreamReader
    ) -> Iterator[dict[str, Any]]:
        """Yield the records of one partition (ndjson datasets)."""
        ...

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        """Yield the bytes of the original file of one partition (file datasets)."""
        ...

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        """Yield the records of a file produced by ``download``."""
        ...


class Source(Protocol):
    """A data source, registered through the ``lumescope.sources`` entry point."""

    @property
    def name(self) -> str:
        """Snake_case English name; the entry point name must match it."""
        ...

    @property
    def http_config(self) -> HttpConfig:
        """HTTP settings shared by the datasets that do not override them."""
        ...

    @property
    def datasets(self) -> Sequence[Dataset]:
        """Every dataset of the source."""
        ...

    @property
    def timezone(self) -> str | None:
        """IANA zone the upstream's dates are in; None uses LUME_TIMEZONE.

        The core's clock reads "today" in this zone before handing it to
        ``Dataset.partitions``.
        """
        ...
