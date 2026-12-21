"""Idempotent runner: writes any registered source's partitions to the lake.

For each partition, in dependency order between datasets and key order within
one: a ``complete`` manifest is skipped unless forced (``--force``, inside the
dataset's lookback window, or an upstream partition with the same key was
redone in this run); a dataset with ``depends_on`` waits until the upstream
partition with the same key has a complete run; otherwise a new run claims
the partition with a ``running`` manifest version, writes its files under
``{partition}/{run_id}/`` and appends a ``complete`` version only after every
file is stored. An error appends ``failed`` and the next run redoes the
partition. Any error of one partition, lake errors included, is reported as
that partition's ``failed`` result and the run moves on. Nothing is ever
deleted or overwritten.

File datasets (``raw_format="file"``) stream their chunks to the lake with
``put_stream``, a multipart upload of fixed-size parts, so a file of several
GB never sits in memory.

"Today" comes from one clock per dataset: the system date in the source's
declared timezone (``Source.timezone``, else the configured one), or
``RunnerConfig.today`` when set (``--today`` and cassette replay
fix it). The same day is handed to ``Dataset.partitions`` and anchors the
lookback window, so a source never reads the system date itself. A lookback
partition that ``RunnerConfig.replayable`` rejects (no cassette to replay) is
skipped before it is claimed; requested partitions are always attempted.
"""

import gzip
import io
import json
import secrets
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta, tzinfo
from itertools import islice
from typing import Any, Literal

from foz_common.clock import local_date, zone_of
from foz_common.errors import FozError
from foz_common.logging import get_logger
from foz_common.types import Partition
from foz_http import HttpClient, HttpConfig

from foz_ingest.contract import Dataset, Source
from foz_ingest.manifest import (
    Lake,
    Manifest,
    ManifestStore,
    Target,
    begin,
    complete,
    fail,
    iter_ndjson,
    read_files,
)
from foz_ingest.registry import ordered_datasets

ResultStatus = Literal["complete", "skipped", "failed", "blocked"]
TodayFor = Callable[[Source, Dataset, date, date], date]
NOT_REPLAYABLE = "lookback partition has nothing to replay"
PART_SIZE = 50_000
ORIGINAL_FILE = "original"
ULID_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
ULID_LENGTH = 26
ULID_RANDOM_BITS = 80
ULID_TIME_BITS = 48
ULID_CHAR_BITS = 5
MS_PER_SECOND = 1000
DURATION_DIGITS = 3
DEFAULT_TIMEZONE = "America/Sao_Paulo"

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
    note: str | None = None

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
        if self.note is not None:
            record["note"] = self.note
        return record


def log_result(result: PartitionResult) -> None:
    """Log a partition result as one JSON line."""
    logger.info("%s", json.dumps(result.log_record()))


def _no_context(_: Partition) -> AbstractContextManager[object]:
    return nullcontext()


def _always(_: Partition) -> bool:
    return True


@dataclass(frozen=True)
class RunnerConfig:
    """Collaborators and limits of a Runner, all replaceable in tests.

    ``around_partition`` wraps each partition's fetch or download, e.g. to
    replay HTTP from a cassette. ``on_result`` receives every partition result
    as soon as it is known. When ``today`` is None, "today" is the wall clock
    in the source's declared timezone, or ``timezone`` if it declares none;
    otherwise ``today(source, dataset, since, until)`` returns it for each
    dataset run. ``replayable`` says whether a lookback
    partition can run at all; one that cannot is skipped. ``max_records``, when
    set, stops each partition's fetch after that many records and completes it
    with them: a sample, for environments that must stay small.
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
    timezone: tzinfo = field(default_factory=lambda: zone_of(DEFAULT_TIMEZONE))
    today: TodayFor | None = None
    replayable: Callable[[Partition], bool] = _always
    max_records: int | None = None

    def __post_init__(self) -> None:
        """Reject a part size or record cap that could not hold a record."""
        if self.part_size < 1:
            msg = "part_size must be positive"
            raise ValueError(msg)
        if self.max_records is not None and self.max_records < 1:
            msg = "max_records must be positive"
            raise ValueError(msg)


def wall_today(config: RunnerConfig, source: Source) -> date:
    """Return the system date in the source's timezone, else the config's."""
    zone = config.timezone if source.timezone is None else zone_of(source.timezone)
    return local_date(config.now(), zone)


def config_today(
    config: RunnerConfig, source: Source, dataset: Dataset, since: date, until: date
) -> date:
    """Return the day a run of ``config`` treats as today for one dataset."""
    if config.today is not None:
        return config.today(source, dataset, since, until)
    return wall_today(config, source)


class UpstreamNotReadyError(FozError):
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
        """Yield the records of the last complete run of an upstream partition.

        A rerun in progress or a failed rerun does not hide that run.
        """
        upstream = self._allowed.get(dataset)
        if upstream is None:
            msg = f"{dataset!r} is not in depends_on"
            raise UpstreamNotReadyError(msg)
        partition = Partition(self._source, dataset, partition_key)
        manifest = self._store.latest(partition, upstream.schema_version)
        if manifest is None or manifest.last_complete is None:
            msg = f"upstream {self._source}.{dataset} {partition_key} is not complete"
            raise UpstreamNotReadyError(msg)
        return self._read(manifest, upstream)

    def _read(self, manifest: Manifest, upstream: Dataset) -> Iterator[dict[str, Any]]:
        files = () if manifest.last_complete is None else manifest.last_complete.files
        return read_files(self._lake, files, manifest.raw_format, upstream.parse)


def iter_ndjson_gzip(data: bytes) -> Iterator[dict[str, Any]]:
    """Yield the records of one gzip-compressed NDJSON part held in memory."""
    return iter_ndjson(io.BytesIO(data))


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


@dataclass(frozen=True)
class _Outcome:
    status: ResultStatus
    run_id: str | None = None
    records: int | None = None
    error: str | None = None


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
            redone = {
                (r.partition.dataset, r.partition.key)
                for r in results
                if r.status == "complete"
            }
            results.extend(
                self._run_dataset(source, dataset, (since, until), force, redone)
            )
        return results

    def _run_dataset(
        self,
        source: Source,
        dataset: Dataset,
        span: tuple[date, date],
        force: bool,
        redone: set[tuple[str, str]],
    ) -> list[PartitionResult]:
        today = self.today(source, dataset, *span)
        requested = self._partitions(source, dataset, span, today)
        recent = self._lookback(source, dataset, today)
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
                cascaded = any(
                    (upstream, partition.key) in redone
                    for upstream in dataset.depends_on
                )
                forced = force or partition in recent or cascaded
                if partition not in requested and not self._config.replayable(
                    partition
                ):
                    result = PartitionResult(
                        partition, "skipped", None, None, 0.0, note=NOT_REPLAYABLE
                    )
                else:
                    result = self._run_partition(job, partition, forced)
                self._config.on_result(result)
                results.append(result)
        return results

    def today(self, source: Source, dataset: Dataset, since: date, until: date) -> date:
        """Return the day a dataset run treats as today."""
        return config_today(self._config, source, dataset, since, until)

    def _partitions(
        self,
        source: Source,
        dataset: Dataset,
        span: tuple[date, date],
        today: date,
    ) -> set[Partition]:
        found = set(dataset.partitions(*span, today))
        for partition in found:
            if (partition.source, partition.dataset) != (source.name, dataset.name):
                msg = f"{source.name}.{dataset.name} returned partition {partition}"
                raise ValueError(msg)
        return found

    def _lookback(
        self, source: Source, dataset: Dataset, today: date
    ) -> set[Partition]:
        if dataset.lookback_days <= 0:
            return set()
        first = today - timedelta(days=dataset.lookback_days)
        span = (first, today - timedelta(days=1))
        return self._partitions(source, dataset, span, today)

    def _run_partition(
        self, job: _Job, partition: Partition, forced: bool
    ) -> PartitionResult:
        started = self._config.monotonic()
        try:
            outcome = self._attempt(job, partition, forced)
        except Exception as error:
            logger.exception("%s failed", partition)
            outcome = _Outcome("failed", error=_describe(error))
        elapsed = round(self._config.monotonic() - started, DURATION_DIGITS)
        return PartitionResult(
            partition,
            outcome.status,
            outcome.run_id,
            outcome.records,
            elapsed,
            outcome.error,
        )

    def _attempt(self, job: _Job, partition: Partition, forced: bool) -> _Outcome:
        target = Target(partition, job.dataset.schema_version, job.dataset.raw_format)
        previous = self._store.latest(partition, target.schema_version)
        if previous is not None and previous.is_complete and not forced:
            return _Outcome("skipped", previous.latest_run_id, previous.record_count)
        waiting = self._waiting_upstreams(job, partition.key)
        if waiting:
            return _Outcome("blocked", error=f"upstream not complete: {waiting}")
        now = self._config.now()
        claim = begin(
            previous, target, new_run_id(now, self._config.random_bits()), now
        )
        self._store.append(claim)
        try:
            written = self._write(job, target, claim.latest_run_id)
            self._store.append(
                complete(claim, self._config.now(), written.record_count, written.files)
            )
        except Exception as error:
            logger.exception("%s %s failed", partition, claim.latest_run_id)
            message = self._close(fail(claim, self._config.now(), _describe(error)))
            return _Outcome(
                "failed", claim.latest_run_id, error=_join(_describe(error), message)
            )
        return _Outcome("complete", claim.latest_run_id, written.record_count)

    def _close(self, closing: Manifest) -> str | None:
        try:
            self._store.append(closing)
        except Exception as error:
            logger.exception("%s could not be marked failed", closing.partition)
            return _describe(error)
        return None

    def _waiting_upstreams(self, job: _Job, key: str) -> list[str]:
        waiting: list[str] = []
        for upstream in job.source.datasets:
            if upstream.name not in job.dataset.depends_on:
                continue
            partition = Partition(job.source.name, upstream.name, key)
            manifest = self._store.latest(partition, upstream.schema_version)
            if manifest is None or not manifest.is_ready:
                waiting.append(upstream.name)
        return waiting

    def _write(self, job: _Job, target: Target, run_id: str) -> _Written:
        prefix = target.run_prefix(run_id)
        with self._config.around_partition(target.partition):
            if target.raw_format == "file":
                chunks = job.dataset.download(target.partition, job.http)
                key = f"{prefix}{ORIGINAL_FILE}"
                self._lake.put_stream(key, chunks)
                return _Written(None, (key,))
            records = job.dataset.fetch(target.partition, job.http, job.upstream)
            if self._config.max_records is not None:
                records = islice(records, self._config.max_records)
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


def _join(first: str, second: str | None) -> str:
    return first if second is None else f"{first}; {second}"
