"""Idempotent runner: writes any registered source's partitions to the lake.

For each partition, in dependency order between datasets and key order within
one: a ``complete`` manifest is skipped unless forced (``--force`` or inside
the dataset's lookback window); a dataset with ``depends_on`` waits until the
upstream partition with the same key is ``complete``; otherwise a new run
claims the partition with a ``running`` manifest version, writes its files
under ``{partition}/{run_id}/`` and appends a ``complete`` version only after
every file is stored. An error appends ``failed`` and the next run redoes the
partition. Nothing is ever deleted or overwritten.
"""

import gzip
import io
import json
import secrets
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from typing import Any, Literal

from lume_common.logging import get_logger
from lume_common.types import Partition
from lume_http import HttpClient, HttpConfig

from lume_ingest.contract import Dataset, Source
from lume_ingest.manifest import (
    Lake,
    Manifest,
    ManifestConflictError,
    ManifestStore,
    Target,
    begin,
    complete,
    fail,
)
from lume_ingest.registry import ordered_datasets

ResultStatus = Literal["complete", "skipped", "failed", "blocked"]
PART_SIZE = 50_000
ORIGINAL_FILE = "original"
ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
ULID_LENGTH = 26
ULID_RANDOM_BITS = 80
ULID_TIME_BITS = 48
ULID_CHAR_BITS = 5
MS_PER_SECOND = 1000
DURATION_DIGITS = 3

logger = get_logger(__name__)


def new_run_id(now: datetime, random_bits: int) -> str:
    """Return a ULID: 48-bit Unix milliseconds then 80 random bits, base32.

    ULIDs sort by creation time and are ASCII alphanumeric, as lake paths need.
    """
    millis = int(now.timestamp() * MS_PER_SECOND)
    if not 0 <= millis < 1 << ULID_TIME_BITS:
        msg = "run_id time is out of the ULID range"
        raise ValueError(msg)
    value = (millis << ULID_RANDOM_BITS) | (random_bits & ((1 << ULID_RANDOM_BITS) - 1))
    mask = (1 << ULID_CHAR_BITS) - 1
    return "".join(
        ULID_ALPHABET[(value >> (ULID_CHAR_BITS * shift)) & mask]
        for shift in reversed(range(ULID_LENGTH))
    )


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


@dataclass(frozen=True)
class PartitionResult:
    """What happened to one partition in one invocation."""

    partition: Partition
    status: ResultStatus
    run_id: str | None
    records: int | None
    duration_s: float
    error: str | None = None

    def log_record(self) -> dict[str, Any]:
        """Return the structured log line for this partition."""
        record: dict[str, Any] = {
            "source": self.partition.source,
            "dataset": self.partition.dataset,
            "partition": self.partition.key,
            "run_id": self.run_id,
            "records": self.records,
            "status": self.status,
            "duration_s": self.duration_s,
        }
        if self.error is not None:
            record["error"] = self.error
        return record


def log_result(result: PartitionResult) -> None:
    """Log a partition result as one JSON line."""
    logger.info("%s", json.dumps(result.log_record()))


def _no_context(_: Partition) -> AbstractContextManager[object]:
    return nullcontext()


@dataclass(frozen=True)
class RunnerConfig:
    """Collaborators and limits of a Runner, all replaceable in tests.

    ``around_partition`` wraps each partition's fetch or download, e.g. to
    replay HTTP from a cassette. ``on_result`` receives every partition result
    as soon as it is known.
    """

    now: Callable[[], datetime] = utc_now
    monotonic: Callable[[], float] = time.monotonic
    random_bits: Callable[[], int] = field(
        default=lambda: secrets.randbits(ULID_RANDOM_BITS)
    )
    part_size: int = PART_SIZE
    http_factory: Callable[[HttpConfig], HttpClient] = HttpClient
    around_partition: Callable[[Partition], AbstractContextManager[object]] = (
        _no_context
    )
    on_result: Callable[[PartitionResult], None] = log_result

    def __post_init__(self) -> None:
        """Reject a part size that could not hold a record."""
        if self.part_size < 1:
            msg = "part_size must be positive"
            raise ValueError(msg)


class UpstreamNotReadyError(Exception):
    """Raised when an upstream partition is read before it is complete."""


class LakeUpstreamReader:
    """Reads complete upstream partitions of one source from the lake.

    Only the datasets named in ``allowed`` can be read, so a dataset sees the
    upstreams it declared in ``depends_on`` and nothing else.
    """

    def __init__(self, lake: Lake, source: str, allowed: Mapping[str, Dataset]) -> None:
        """Read through ``lake`` the ``allowed`` datasets of ``source``."""
        self._lake = lake
        self._store = ManifestStore(lake)
        self._source = source
        self._allowed = allowed

    def records(self, dataset: str, partition_key: str) -> Iterator[dict[str, Any]]:
        """Yield the records of the latest complete run of an upstream partition."""
        upstream = self._allowed.get(dataset)
        if upstream is None:
            msg = f"{dataset!r} is not in depends_on"
            raise UpstreamNotReadyError(msg)
        partition = Partition(self._source, dataset, partition_key)
        manifest = self._store.latest(partition, upstream.schema_version)
        if manifest is None or not manifest.is_complete:
            msg = f"upstream {self._source}.{dataset} {partition_key} is not complete"
            raise UpstreamNotReadyError(msg)
        return self._read(manifest, upstream)

    def _read(self, manifest: Manifest, upstream: Dataset) -> Iterator[dict[str, Any]]:
        for key in manifest.files:
            data = self._lake.get_bytes(key)
            if manifest.raw_format == "file":
                yield from upstream.parse(io.BytesIO(data))
            else:
                yield from iter_ndjson_gzip(data)


def iter_ndjson_gzip(data: bytes) -> Iterator[dict[str, Any]]:
    """Yield the records of one gzip-compressed NDJSON part."""
    with gzip.GzipFile(fileobj=io.BytesIO(data), mode="rb") as stream:
        for line in stream:
            if line.strip():
                yield json.loads(line)


def encode_part(lines: Sequence[bytes]) -> bytes:
    """Return gzip-compressed NDJSON for lines; identical input, identical bytes."""
    buffer = io.BytesIO()
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as stream:
        stream.writelines(lines)
    return buffer.getvalue()


def part_name(index: int) -> str:
    """Return the file name of part ``index`` of a run."""
    return f"part-{index:05d}.ndjson.gz"


@dataclass(frozen=True)
class _Written:
    record_count: int | None
    files: tuple[str, ...]


@dataclass(frozen=True)
class _Job:
    source: Source
    dataset: Dataset
    http: HttpClient
    upstream: LakeUpstreamReader


class Runner:
    """Runs datasets of a source over a date range, idempotently."""

    def __init__(self, lake: Lake, config: RunnerConfig | None = None) -> None:
        """Write to ``lake``; ``config`` defaults to the real clock and HTTP."""
        self._lake = lake
        self._store = ManifestStore(lake)
        self._config = config or RunnerConfig()

    def run(
        self,
        source: Source,
        datasets: Sequence[str] | None,
        since: date,
        until: date,
        *,
        force: bool = False,
    ) -> list[PartitionResult]:
        """Run ``datasets`` (all when None) of ``source`` from since to until.

        Besides the requested range, partitions within each dataset's lookback
        window (the ``lookback_days`` days before today) are redone even when
        complete. Partitions run one at a time; a failure is recorded and the
        run moves on to the next partition.
        """
        if until < since:
            msg = "until must not be before since"
            raise ValueError(msg)
        results: list[PartitionResult] = []
        for dataset in ordered_datasets(source, datasets):
            results.extend(self._run_dataset(source, dataset, since, until, force))
        return results

    def _run_dataset(
        self, source: Source, dataset: Dataset, since: date, until: date, force: bool
    ) -> list[PartitionResult]:
        requested = self._partitions(source, dataset, since, until)
        recent = self._lookback(source, dataset)
        planned = sorted({*requested, *recent}, key=lambda item: item.key)
        allowed = {
            upstream.name: upstream
            for upstream in source.datasets
            if upstream.name in dataset.depends_on
        }
        reader = LakeUpstreamReader(self._lake, source.name, allowed)
        config = dataset.http_config or source.http_config
        results: list[PartitionResult] = []
        with self._config.http_factory(config) as http:
            job = _Job(source, dataset, http, reader)
            for partition in planned:
                result = self._run_partition(
                    job, partition, force or partition in recent
                )
                self._config.on_result(result)
                results.append(result)
        return results

    def _partitions(
        self, source: Source, dataset: Dataset, since: date, until: date
    ) -> set[Partition]:
        found = set(dataset.partitions(since, until))
        for partition in found:
            if (partition.source, partition.dataset) != (source.name, dataset.name):
                msg = f"{source.name}.{dataset.name} returned partition {partition}"
                raise ValueError(msg)
        return found

    def _lookback(self, source: Source, dataset: Dataset) -> set[Partition]:
        if dataset.lookback_days <= 0:
            return set()
        today = self._config.now().astimezone(UTC).date()
        first = today - timedelta(days=dataset.lookback_days)
        return self._partitions(source, dataset, first, today - timedelta(days=1))

    def _run_partition(
        self, job: _Job, partition: Partition, forced: bool
    ) -> PartitionResult:
        started = self._config.monotonic()
        target = Target(partition, job.dataset.schema_version, job.dataset.raw_format)

        def result(
            status: ResultStatus,
            run_id: str | None,
            records: int | None,
            error: str | None = None,
        ) -> PartitionResult:
            elapsed = round(self._config.monotonic() - started, DURATION_DIGITS)
            return PartitionResult(partition, status, run_id, records, elapsed, error)

        previous = self._store.latest(partition, target.schema_version)
        if previous is not None and previous.is_complete and not forced:
            return result("skipped", previous.latest_run_id, previous.record_count)
        waiting = self._waiting_upstreams(job, partition.key)
        if waiting:
            return result("blocked", None, None, f"upstream not complete: {waiting}")
        now = self._config.now()
        claim = begin(
            previous, target, new_run_id(now, self._config.random_bits()), now
        )
        try:
            self._store.append(claim)
        except ManifestConflictError as error:
            return result("failed", claim.latest_run_id, None, _describe(error))
        try:
            written = self._write(job, target, claim.latest_run_id)
        except Exception as error:
            logger.exception("%s %s failed", partition, claim.latest_run_id)
            closing = fail(claim, self._config.now(), _describe(error))
            return result(
                "failed", claim.latest_run_id, None, self._close(closing, error)
            )
        closing = complete(
            claim, self._config.now(), written.record_count, written.files
        )
        try:
            self._store.append(closing)
        except ManifestConflictError as error:
            return result("failed", claim.latest_run_id, None, _describe(error))
        return result("complete", claim.latest_run_id, written.record_count)

    def _close(self, closing: Manifest, cause: Exception) -> str:
        try:
            self._store.append(closing)
        except ManifestConflictError as error:
            return f"{_describe(cause)}; {_describe(error)}"
        return _describe(cause)

    def _waiting_upstreams(self, job: _Job, key: str) -> list[str]:
        waiting: list[str] = []
        for upstream in job.source.datasets:
            if upstream.name not in job.dataset.depends_on:
                continue
            partition = Partition(job.source.name, upstream.name, key)
            manifest = self._store.latest(partition, upstream.schema_version)
            if manifest is None or not manifest.is_complete:
                waiting.append(upstream.name)
        return waiting

    def _write(self, job: _Job, target: Target, run_id: str) -> _Written:
        prefix = target.run_prefix(run_id)
        with self._config.around_partition(target.partition):
            if target.raw_format == "file":
                chunks = job.dataset.download(target.partition, job.http)
                key = f"{prefix}{ORIGINAL_FILE}"
                self._lake.put_bytes(key, b"".join(chunks))
                return _Written(None, (key,))
            records = job.dataset.fetch(target.partition, job.http, job.upstream)
            return self._write_parts(prefix, records)

    def _write_parts(self, prefix: str, records: Iterable[dict[str, Any]]) -> _Written:
        files: list[str] = []
        lines: list[bytes] = []
        count = 0
        for record in records:
            lines.append(json.dumps(record, ensure_ascii=False).encode() + b"\n")
            count += 1
            if len(lines) == self._config.part_size:
                files.append(self._put_part(prefix, len(files), lines))
                lines = []
        if lines:
            files.append(self._put_part(prefix, len(files), lines))
        return _Written(count, tuple(files))

    def _put_part(self, prefix: str, index: int, lines: Sequence[bytes]) -> str:
        key = f"{prefix}{part_name(index)}"
        self._lake.put_bytes(key, encode_part(lines))
        return key


def _describe(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}"
