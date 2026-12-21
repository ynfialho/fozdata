"""Partition manifests, stored as append-only versions in the lake.

The lake never overwrites, so a manifest is never updated in place. Each state
change of a partition writes a new, complete manifest document at
``raw/{source}/{dataset}/v{n}/{key}/_manifest/{sequence:010d}.json`` and the
highest sequence is the current state. Older versions stay as an audit trail.

Writers append with put-if-absent on the next sequence, which acts as a
compare-and-swap: when two runners race for the same partition, only one can
write sequence N+1, and the other gets ManifestConflictError instead of
silently forking the history. Every document carries its ``sequence`` and
``latest_run_id``, so two different writers never produce identical bytes
(which put-if-absent would accept as a retry of the same write).

A run writes two versions: ``running`` when it claims the partition, then
``complete`` or ``failed``. The top-level fields describe that latest attempt;
``runs`` keeps every earlier attempt, oldest first. Any status other than
``complete``, including a ``running`` left by a crashed process, is redone by
the next run.

Readers never use the latest attempt directly. ``last_complete`` names the
most recent run whose files are all in the lake and is carried forward
unchanged by ``running`` and ``failed`` versions, so reprocessing only swaps
it when the new run completes. A partition with a ``last_complete`` run is
ready for readers (upstream dependents, the bronze loader) even while a rerun
is in progress or after a rerun failed.

``read_files`` streams the records of a run's files for every reader
(upstream dependents, the bronze loader, ``foz verify``): NDJSON parts are
decompressed as they are read, and an original file is spooled to a bounded
seekable copy before ``parse`` sees it, so no file is ever held whole.

This module imports only foz_common and foz_lake, so the bronze loader can
use it without pulling in the HTTP side of ingestion.
"""

import gzip
import json
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import IO, Any, Literal, Protocol

from foz_common.errors import FozError
from foz_common.types import Partition
from foz_lake import KeyExistsError, paths, spool
from pydantic import BaseModel, ConfigDict

ManifestStatus = Literal["running", "complete", "failed"]
StoredFormat = Literal["ndjson", "file"]
RUNNING: ManifestStatus = "running"
COMPLETE: ManifestStatus = "complete"
FAILED: ManifestStatus = "failed"


class Lake(Protocol):
    """The part of foz_lake.LakeClient that ingestion uses."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at a new key, or raise KeyExistsError."""
        ...

    def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
        """Write the concatenated chunks at a new key, or raise KeyExistsError."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, or raise KeyNotFoundError."""
        ...

    def open_stream(self, key: str) -> IO[bytes]:
        """Return a reader over the content at key; the caller closes it."""
        ...

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under prefix, in lexicographic order."""
        ...


Parser = Callable[[IO[bytes]], Iterator[dict[str, Any]]]


def iter_ndjson(stream: IO[bytes]) -> Iterator[dict[str, Any]]:
    """Yield the records of one gzip-compressed NDJSON stream."""
    with gzip.GzipFile(fileobj=stream, mode="rb") as lines:
        for line in lines:
            if line.strip():
                yield json.loads(line)


def read_files(
    lake: Lake, files: Sequence[str], raw_format: StoredFormat, parse: Parser | None
) -> Iterator[dict[str, Any]]:
    """Yield the records of a run's files, streaming each one from the lake.

    ``parse`` reads original files (``raw_format="file"``) from a seekable,
    spooled copy; NDJSON parts need no parser.
    """
    if raw_format == "file" and parse is None:
        msg = "a file dataset needs a parser"
        raise ValueError(msg)
    for key in files:
        with lake.open_stream(key) as stream:
            if raw_format == "file" and parse is not None:
                with spool(stream) as seekable:
                    yield from parse(seekable)
            else:
                yield from iter_ndjson(stream)


class ManifestConflictError(FozError):
    """Raised when another writer already appended the same manifest version."""


@dataclass(frozen=True)
class Target:
    """Where a dataset partition lives in the lake and how it is stored."""

    partition: Partition
    schema_version: int
    raw_format: StoredFormat

    def run_prefix(self, run_id: str) -> str:
        """Return the key prefix holding the files of one run."""
        return paths.raw_run_prefix(self.partition, self.schema_version, run_id)


class RunRecord(BaseModel):
    """One attempt at a partition, as kept in a manifest's history."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str
    status: ManifestStatus
    record_count: int | None
    started_at: datetime
    finished_at: datetime | None


class CompleteRun(BaseModel):
    """The last run of a partition whose files are all in the lake."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    run_id: str
    record_count: int | None
    files: tuple[str, ...]
    finished_at: datetime


class Manifest(BaseModel):
    """One version of a partition manifest."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    source: str
    dataset: str
    partition_key: str
    schema_version: int
    raw_format: StoredFormat
    sequence: int
    latest_run_id: str
    status: ManifestStatus
    record_count: int | None
    started_at: datetime
    finished_at: datetime | None
    files: tuple[str, ...]
    error: str | None
    runs: tuple[RunRecord, ...]
    last_complete: CompleteRun | None

    @property
    def partition(self) -> Partition:
        """Return the partition this manifest describes."""
        return Partition(self.source, self.dataset, self.partition_key)

    @property
    def target(self) -> Target:
        """Return where this partition lives in the lake."""
        return Target(self.partition, self.schema_version, self.raw_format)

    @property
    def run(self) -> RunRecord:
        """Return the latest attempt as a history record."""
        return RunRecord(
            run_id=self.latest_run_id,
            status=self.status,
            record_count=self.record_count,
            started_at=self.started_at,
            finished_at=self.finished_at,
        )

    @property
    def is_complete(self) -> bool:
        """Return whether the latest attempt completed."""
        return self.status == COMPLETE

    @property
    def is_ready(self) -> bool:
        """Return whether some run of this partition completed, for readers."""
        return self.last_complete is not None


def begin(
    previous: Manifest | None, target: Target, run_id: str, started_at: datetime
) -> Manifest:
    """Return the ``running`` version that claims a partition for a new run."""
    history = () if previous is None else (*previous.runs, previous.run)
    return Manifest(
        source=target.partition.source,
        dataset=target.partition.dataset,
        partition_key=target.partition.key,
        schema_version=target.schema_version,
        raw_format=target.raw_format,
        sequence=1 if previous is None else previous.sequence + 1,
        latest_run_id=run_id,
        status=RUNNING,
        record_count=None,
        started_at=started_at,
        finished_at=None,
        files=(),
        error=None,
        runs=history,
        last_complete=None if previous is None else previous.last_complete,
    )


def complete(
    claim: Manifest,
    finished_at: datetime,
    record_count: int | None,
    files: Sequence[str],
) -> Manifest:
    """Return the version that marks the run of ``claim`` complete."""
    return claim.model_copy(
        update={
            "sequence": claim.sequence + 1,
            "status": COMPLETE,
            "finished_at": finished_at,
            "record_count": record_count,
            "files": tuple(files),
            "last_complete": CompleteRun(
                run_id=claim.latest_run_id,
                record_count=record_count,
                files=tuple(files),
                finished_at=finished_at,
            ),
        }
    )


def fail(claim: Manifest, finished_at: datetime, error: str) -> Manifest:
    """Return the version that marks the run of ``claim`` failed."""
    return claim.model_copy(
        update={
            "sequence": claim.sequence + 1,
            "status": FAILED,
            "finished_at": finished_at,
            "error": error,
        }
    )


class ManifestStore:
    """Reads the current manifest of a partition and appends new versions."""

    def __init__(self, lake: Lake) -> None:
        """Use ``lake`` for every read and write."""
        self._lake = lake

    def latest(self, partition: Partition, schema_version: int) -> Manifest | None:
        """Return the highest manifest version of a partition, or None."""
        versions = self._versions(partition, schema_version)
        if not versions:
            return None
        sequence, key = versions[-1]
        manifest = self._read(key)
        if manifest.sequence != sequence or manifest.partition != partition:
            msg = f"manifest {key} does not match its key"
            raise ValueError(msg)
        return manifest

    def history(self, partition: Partition, schema_version: int) -> list[Manifest]:
        """Return every manifest version of a partition, oldest first."""
        return [self._read(key) for _, key in self._versions(partition, schema_version)]

    def append(self, manifest: Manifest) -> None:
        """Write a new version, or raise ManifestConflictError if it exists."""
        key = paths.manifest_key(
            manifest.partition, manifest.schema_version, manifest.sequence
        )
        try:
            self._lake.put_bytes(key, manifest.model_dump_json(indent=2).encode())
        except KeyExistsError as error:
            msg = f"another writer already appended {key}"
            raise ManifestConflictError(msg) from error

    def _versions(
        self, partition: Partition, schema_version: int
    ) -> list[tuple[int, str]]:
        prefix = paths.manifest_prefix(partition, schema_version)
        return sorted(
            (sequence, key)
            for key in self._lake.list(prefix)
            if (sequence := paths.manifest_sequence(key)) is not None
        )

    def _read(self, key: str) -> Manifest:
        return Manifest.model_validate_json(self._lake.get_bytes(key))
