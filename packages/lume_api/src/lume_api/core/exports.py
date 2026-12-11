"""Snapshots and exports: whole datasets as files, served by signed URL.

Files live in the lake under an exports root (``exports/`` by default)::

    snapshots/{dataset}/{snapshot_at}/part-00000.parquet ... _manifest.json
    jobs/{export_id}/part-00000.parquet (or .ndjson.gz) ...

Both read rows in ``(updated_at, row_id)`` order up to a watermark taken
inside the reading transaction: ``now() - sync_lag_seconds``, the bound a sync
page never passes. A full snapshot holds every row with ``updated_at`` at or
below its watermark, soft-deleted rows (tombstones) included; a delta holds
the rows with ``updated_at`` above the watermark of the snapshot before it and
at or below its own. The watermark is the snapshot's ``snapshot_at``. Loading
the latest full snapshot, then each later delta, upserting by primary key,
then syncing with ``updated_since`` equal to the last ``snapshot_at``, gives
the table as the API sees it. A folder counts only once its
``_manifest.json``, written last, exists.

Only datasets the registry marks ``redistributable`` leave as files, and only
for plans with snapshots or with exports left this month. An export holds
live rows matching the registry filters; its ``as_of`` is its watermark.
"""

import json
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http import HTTPStatus
from string import Template
from typing import Any, Literal, Protocol, cast, get_args

import asyncpg
from lume_datasets.registry import TOMBSTONE_COLUMN, DatasetSpec
from redis.asyncio import Redis

from lume_api.core.auth import PlanLimits, Principal
from lume_api.core.errors import ApiError, Problem
from lume_api.core.query import Condition, Query, quote, select_columns

SnapshotKind = Literal["full", "delta"]
ExportFormat = Literal["parquet", "ndjson"]
ExportStatus = Literal["queued", "running", "complete", "failed"]
DEFAULT_ROOT = "exports/"
SNAPSHOTS = "snapshots"
JOBS = "jobs"
MANIFEST = "_manifest.json"
SIGNED_URL_SECONDS = 3600
STAMP_FORMAT = "%Y%m%dT%H%M%S%fZ"
SUFFIXES: dict[str, str] = {"parquet": ".parquet", "ndjson": ".ndjson.gz"}
SNAPSHOT_FORMAT = "parquet"
SNAPSHOT_COMPRESSION = "zstd"
EXPORT_ID_PREFIX = "exp_"
WATERMARK_SQL = "SELECT now() - make_interval(secs => $1::double precision)"
_RANGE = Template(
    "SELECT ${columns} FROM ${table} WHERE ${where} ORDER BY updated_at, row_id"
)
_LOCK_ACCOUNT = "SELECT id FROM billing.accounts WHERE id = $1 FOR UPDATE"
_COUNT_MONTH = """
SELECT count(*) FROM billing.exports
WHERE account_id = $1 AND status <> 'failed'
AND NOT (
    status = 'running'
    AND heartbeat_at < now() - make_interval(secs => $3::double precision)
)
AND created_at >= date_trunc('month', now() AT TIME ZONE $2) AT TIME ZONE $2
"""
_INSERT = """
INSERT INTO billing.exports (id, account_id, dataset, format, filters)
VALUES ($1, $2, $3, $4, $5::jsonb)
RETURNING id, account_id, dataset, format, filters, status, created_at, started_at,
finished_at, as_of, row_count, files, error, attempts, heartbeat_at
"""
_FIND = """
SELECT id, account_id, dataset, format, filters, status, created_at, started_at,
finished_at, as_of, row_count, files, error, attempts, heartbeat_at
FROM billing.exports WHERE id = $1
"""
_EXPIRE = """
UPDATE billing.exports SET status = 'failed', finished_at = now(), error = $3
WHERE status = 'running' AND attempts >= $2
AND heartbeat_at < now() - make_interval(secs => $1::double precision)
"""
_CLAIM = """
UPDATE billing.exports
SET status = 'running', started_at = now(), heartbeat_at = now(),
    attempts = attempts + 1
WHERE id = (
    SELECT id FROM billing.exports
    WHERE ($1::text IS NULL OR id = $1) AND (
        status = 'queued'
        OR (
            status = 'running' AND attempts < $3
            AND heartbeat_at < now() - make_interval(secs => $2::double precision)
        )
    )
    ORDER BY created_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
)
RETURNING id, account_id, dataset, format, filters, status, created_at, started_at,
finished_at, as_of, row_count, files, error, attempts, heartbeat_at
"""
_HEARTBEAT = (
    "UPDATE billing.exports SET heartbeat_at = now() "
    "WHERE id = $1 AND status = 'running' AND attempts = $2"
)
_COMPLETE = (
    "UPDATE billing.exports SET status = 'complete', finished_at = now(), "
    "as_of = $3, row_count = $4, files = $5::jsonb "
    "WHERE id = $1 AND status = 'running' AND attempts = $2"
)
_FAIL = (
    "UPDATE billing.exports SET status = 'failed', finished_at = now(), "
    "error = $3 WHERE id = $1 AND status = 'running' AND attempts = $2"
)
LEASE_SECONDS = 600.0
MAX_ATTEMPTS = 3
ABANDONED = "The export was abandoned by its workers; retry it."


def stamp(moment: datetime) -> str:
    """Return a UTC moment as a fixed-width folder name that sorts by time."""
    return moment.astimezone(UTC).strftime(STAMP_FORMAT)


def parse_stamp(text: str) -> datetime:
    """Return the moment of a folder name made by :func:`stamp`."""
    return datetime.strptime(text, STAMP_FORMAT).replace(tzinfo=UTC)


def _is_stamp(text: str) -> bool:
    try:
        parse_stamp(text)
    except ValueError:
        return False
    return True


def snapshot_prefix(root: str, dataset: str) -> str:
    """Return the prefix holding every snapshot of a dataset."""
    return f"{root}{SNAPSHOTS}/{dataset}/"


def snapshot_folder(root: str, dataset: str, snapshot_at: datetime) -> str:
    """Return the folder of one snapshot."""
    return f"{snapshot_prefix(root, dataset)}{stamp(snapshot_at)}/"


def job_folder(root: str, export_id: str, attempt: int) -> str:
    """Return the folder of the files of one attempt at an export.

    Each attempt writes to its own folder, since the lake never replaces a key.
    """
    return f"{root}{JOBS}/{export_id}/{attempt}/"


def part_name(index: int, file_format: str) -> str:
    """Return the name of the ``index``-th file of a snapshot or export."""
    return f"part-{index:05d}{SUFFIXES[file_format]}"


@dataclass(frozen=True)
class FileEntry:
    """One file of a snapshot or export: its name in the folder, rows and size."""

    name: str
    rows: int
    size: int

    def to_dict(self) -> dict[str, Any]:
        """Return the entry as manifests store it."""
        return {"name": self.name, "rows": self.rows, "bytes": self.size}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "FileEntry":
        """Return the entry a manifest stores."""
        return cls(str(data["name"]), int(data["rows"]), int(data["bytes"]))


def _moment(value: Any) -> datetime | None:
    return None if value is None else datetime.fromisoformat(str(value))


@dataclass(frozen=True)
class SnapshotManifest:
    """What ``_manifest.json`` says about one snapshot."""

    dataset: str
    kind: SnapshotKind
    snapshot_at: datetime
    since: datetime | None
    row_count: int
    tombstone_count: int
    columns: tuple[str, ...]
    files: tuple[FileEntry, ...]
    created_at: datetime

    def to_json(self) -> bytes:
        """Return the manifest document."""
        document = {
            "dataset": self.dataset,
            "kind": self.kind,
            "snapshot_at": self.snapshot_at.astimezone(UTC).isoformat(),
            "since": None if self.since is None else self.since.isoformat(),
            "format": SNAPSHOT_FORMAT,
            "compression": SNAPSHOT_COMPRESSION,
            "row_count": self.row_count,
            "tombstone_count": self.tombstone_count,
            "columns": list(self.columns),
            "files": [entry.to_dict() for entry in self.files],
            "created_at": self.created_at.astimezone(UTC).isoformat(),
        }
        return (json.dumps(document, indent=2) + "\n").encode()

    @classmethod
    def from_json(cls, data: bytes) -> "SnapshotManifest":
        """Return the manifest of a ``_manifest.json`` document."""
        document = cast("dict[str, Any]", json.loads(data))
        kind = str(document["kind"])
        if kind not in get_args(SnapshotKind):
            msg = f"unknown snapshot kind {kind!r}"
            raise ValueError(msg)
        snapshot_at = _moment(document["snapshot_at"])
        created_at = _moment(document["created_at"])
        if snapshot_at is None or created_at is None:
            msg = "a manifest needs snapshot_at and created_at"
            raise ValueError(msg)
        files = cast("list[Mapping[str, Any]]", document["files"])
        return cls(
            dataset=str(document["dataset"]),
            kind=cast("SnapshotKind", kind),
            snapshot_at=snapshot_at,
            since=_moment(document.get("since")),
            row_count=int(document["row_count"]),
            tombstone_count=int(document["tombstone_count"]),
            columns=tuple(str(c) for c in document["columns"]),
            files=tuple(FileEntry.from_dict(entry) for entry in files),
            created_at=created_at,
        )


class SnapshotStore(Protocol):
    """The lake operations snapshots and exports are read with."""

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under ``prefix``, in lexicographic order."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content at ``key``."""
        ...

    def signed_url(self, key: str, ttl_s: int) -> str:
        """Return a time-limited download URL for ``key``."""
        ...


def manifest_keys(store: SnapshotStore, root: str, dataset: str) -> list[str]:
    """Return the manifest keys of a dataset's complete snapshots, oldest first."""
    prefix = snapshot_prefix(root, dataset)
    found: list[str] = []
    for key in store.list(prefix):
        folder, _, name = key.removeprefix(prefix).partition("/")
        if name == MANIFEST and _is_stamp(folder):
            found.append(key)
    return sorted(found)


def latest_manifest(
    store: SnapshotStore, root: str, dataset: str
) -> SnapshotManifest | None:
    """Return the newest snapshot of a dataset, full or delta, if any."""
    keys = manifest_keys(store, root, dataset)
    return SnapshotManifest.from_json(store.get_bytes(keys[-1])) if keys else None


def rebuild_chain(
    store: SnapshotStore, root: str, dataset: str
) -> list[SnapshotManifest]:
    """Return the latest full snapshot and every later delta, oldest first.

    Empty when the dataset has no full snapshot yet.
    """
    chain: list[SnapshotManifest] = []
    for key in reversed(manifest_keys(store, root, dataset)):
        manifest = SnapshotManifest.from_json(store.get_bytes(key))
        chain.append(manifest)
        if manifest.kind == "full":
            return chain[::-1]
    return []


def forbidden(slug: str, detail: str, **extensions: Any) -> ApiError:
    """Return a 403 error."""
    return ApiError(Problem(HTTPStatus.FORBIDDEN, slug, detail, extensions=extensions))


def require_redistributable(spec: DatasetSpec) -> None:
    """Raise a 403 unless the registry lets the dataset leave as files."""
    if not spec.redistributable:
        detail = (
            f"Dataset {spec.name} is not redistributable: its source licence "
            "does not allow bulk files."
        )
        raise forbidden(
            "not-redistributable", detail, dataset=spec.name, license=spec.license
        )


def require_snapshots(plan: PlanLimits) -> None:
    """Raise a 403 unless the plan includes snapshots."""
    if not plan.snapshots:
        detail = f"The {plan.name} plan does not include snapshots."
        raise forbidden("snapshots-not-in-plan", detail, plan=plan.plan_id)


def require_exports(plan: PlanLimits) -> None:
    """Raise a 403 when the plan allows no exports at all."""
    if plan.exports_per_month == 0:
        detail = f"The {plan.name} plan does not include exports."
        raise forbidden("exports-not-in-plan", detail, plan=plan.plan_id)


def export_quota_exceeded(used: int, quota: int, upgrade_url: str) -> ApiError:
    """Return a 402 error for a spent monthly exports allowance."""
    return ApiError(
        Problem(
            HTTPStatus.PAYMENT_REQUIRED,
            "export-quota-exceeded",
            f"Monthly exports quota of {quota} used ({used}); upgrade to continue.",
            extensions={
                "exports_used": used,
                "exports_quota": quota,
                "upgrade_url": upgrade_url,
            },
            headers=(("Link", f'<{upgrade_url}>; rel="payment"'),),
        )
    )


def unavailable() -> ApiError:
    """Return a 503 error for a server without a lake to serve files from."""
    return ApiError(
        Problem(
            HTTPStatus.SERVICE_UNAVAILABLE,
            "exports-unavailable",
            "Snapshots and exports are not available on this server.",
        )
    )


def export_not_found(export_id: str) -> ApiError:
    """Return a 404 error for an export the account does not have."""
    return ApiError(
        Problem(HTTPStatus.NOT_FOUND, "export-not-found", f"No export {export_id}.")
    )


@dataclass(frozen=True)
class RowRange:
    """Which rows a snapshot or export reads.

    ``until`` is the watermark; ``since``, when set, is the watermark of the
    snapshot before, excluded. ``live_only`` leaves tombstones out.
    """

    until: datetime
    since: datetime | None = None
    live_only: bool = False


def range_query(
    spec: DatasetSpec, rows: RowRange, conditions: Sequence[Condition] = ()
) -> Query:
    """Return the rows of a range in ``(updated_at, row_id)`` order, unbounded."""
    args: list[Any] = [rows.until]
    where = ["updated_at <= $1"]
    if rows.since is not None:
        args.append(rows.since)
        where.append(f"updated_at > ${len(args)}")
    if rows.live_only:
        where.append(f"{quote(TOMBSTONE_COLUMN)} IS NULL")
    for condition in conditions:
        args.append(condition.value)
        where.append(f"{quote(condition.column)} {condition.operator} ${len(args)}")
    sql = _RANGE.substitute(
        columns=select_columns(spec, sync=True),
        table=spec.table,
        where=" AND ".join(where),
    )
    return Query(sql, tuple(args))


@dataclass(frozen=True)
class ExportJob:
    """One row of ``billing.exports``."""

    id: str
    account_id: int
    dataset: str
    format: ExportFormat
    filters: tuple[tuple[str, str], ...]
    status: ExportStatus
    created_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None
    as_of: datetime | None = None
    row_count: int | None = None
    files: tuple[FileEntry, ...] = ()
    error: str | None = None
    attempts: int = 0
    heartbeat_at: datetime | None = None

    @classmethod
    def from_record(cls, record: asyncpg.Record) -> "ExportJob":
        """Return the job of a ``billing.exports`` row."""
        filters = cast("list[list[str]]", json.loads(record["filters"]))
        files = cast(
            "list[Mapping[str, Any]]",
            json.loads(record["files"]) if record["files"] else [],
        )
        return cls(
            id=record["id"],
            account_id=int(record["account_id"]),
            dataset=record["dataset"],
            format=record["format"],
            filters=tuple((str(name), str(value)) for name, value in filters),
            status=record["status"],
            created_at=record["created_at"],
            started_at=record["started_at"],
            finished_at=record["finished_at"],
            as_of=record["as_of"],
            row_count=record["row_count"],
            files=tuple(FileEntry.from_dict(entry) for entry in files),
            error=record["error"],
            attempts=int(record["attempts"]),
            heartbeat_at=record["heartbeat_at"],
        )


def new_export_id() -> str:
    """Return a fresh export id."""
    return EXPORT_ID_PREFIX + uuid.uuid4().hex


@dataclass(frozen=True)
class ExportRequest:
    """What a client asked to export."""

    spec: DatasetSpec
    format: ExportFormat
    filters: tuple[tuple[str, str], ...] = ()


async def create_export(
    pool: asyncpg.Pool, principal: Principal, request: ExportRequest, access: "Exports"
) -> ExportJob:
    """Record a queued export, counting it against the plan's monthly exports.

    The account row is locked while counting, so concurrent requests cannot
    both take the last export of the month. Failed exports do not count, nor
    running ones whose lease lapsed: they are retried or failed later.
    """
    quota = principal.plan.exports_per_month
    filters = json.dumps([list(pair) for pair in request.filters])
    async with pool.acquire() as connection, connection.transaction():
        await connection.execute(_LOCK_ACCOUNT, principal.account_id)
        if quota is not None:
            used = int(
                await connection.fetchval(
                    _COUNT_MONTH,
                    principal.account_id,
                    access.timezone,
                    access.lease.seconds,
                )
            )
            if used >= quota:
                raise export_quota_exceeded(used, quota, access.upgrade_url)
        record = await connection.fetchrow(
            _INSERT,
            new_export_id(),
            principal.account_id,
            request.spec.name,
            request.format,
            filters,
        )
    if record is None:
        msg = "INSERT ... RETURNING returned no row"
        raise RuntimeError(msg)
    return ExportJob.from_record(record)


async def find_export(pool: asyncpg.Pool, export_id: str) -> ExportJob | None:
    """Return an export by id, whoever owns it."""
    record = await pool.fetchrow(_FIND, export_id)
    return None if record is None else ExportJob.from_record(record)


@dataclass(frozen=True)
class Lease:
    """How long a running export stays a worker's without a heartbeat.

    An export whose heartbeat is older than ``seconds`` is claimed again, up
    to ``max_attempts`` attempts; after that it is failed.
    """

    seconds: float = LEASE_SECONDS
    max_attempts: int = MAX_ATTEMPTS


async def claim_export(
    pool: asyncpg.Pool, export_id: str | None = None, lease: Lease | None = None
) -> ExportJob | None:
    """Mark an export running and return it; the oldest if no id is given.

    A queued export, or a running one whose lease lapsed, can be claimed.
    Lapsed exports out of attempts are failed first. Returns None when there
    is nothing to claim (another worker took it, or nothing waits).
    """
    terms = lease or Lease()
    await pool.execute(_EXPIRE, terms.seconds, terms.max_attempts, ABANDONED)
    record = await pool.fetchrow(_CLAIM, export_id, terms.seconds, terms.max_attempts)
    return None if record is None else ExportJob.from_record(record)


async def heartbeat_export(pool: asyncpg.Pool, job: "ExportJob") -> bool:
    """Renew the lease of a running attempt; False if it is no longer ours."""
    status = await pool.execute(_HEARTBEAT, job.id, job.attempts)
    return status.endswith(" 1")


@dataclass(frozen=True)
class ExportResult:
    """What a finished export wrote."""

    as_of: datetime
    row_count: int
    files: tuple[FileEntry, ...]


async def complete_export(
    pool: asyncpg.Pool, job: "ExportJob", result: ExportResult
) -> None:
    """Mark a running attempt complete with its files.

    Does nothing if the attempt lost its lease to another one.
    """
    files = json.dumps([entry.to_dict() for entry in result.files])
    await pool.execute(
        _COMPLETE, job.id, job.attempts, result.as_of, result.row_count, files
    )


async def fail_export(pool: asyncpg.Pool, job: "ExportJob", error: str) -> None:
    """Mark a running attempt failed with the reason, unless it lost its lease."""
    await pool.execute(_FAIL, job.id, job.attempts, error)


def _text(value: object) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class ExportQueue:
    """Export ids waiting for a worker, as a Redis list.

    The database is the record of every export; the queue only wakes a
    worker. A worker that finds the queue empty still claims any export left
    queued, so an id lost from Redis delays an export but never drops it.
    """

    def __init__(self, client: Redis, prefix: str) -> None:
        self._client = client
        self.key = f"{prefix}exports:queue"

    async def push(self, export_id: str) -> None:
        """Queue an export id."""
        await self._client.lpush(self.key, export_id)

    async def pop(self, timeout: float) -> str | None:
        """Return the oldest queued id, waiting up to ``timeout`` seconds.

        A ``timeout`` of zero or less does not wait.
        """
        if timeout <= 0:
            value = await self._client.rpop(self.key)
            return None if value is None else _text(value)
        reply = await self._client.brpop([self.key], timeout=timeout)
        if reply is None:
            return None
        return _text(cast("Sequence[object]", reply)[1])


@dataclass
class Exports:
    """What snapshot and export routes read and write."""

    pool: asyncpg.Pool
    queue: ExportQueue
    store: SnapshotStore | None
    root: str = DEFAULT_ROOT
    timezone: str = "UTC"
    upgrade_url: str = "/pricing"
    url_seconds: int = SIGNED_URL_SECONDS
    lease: Lease = field(default_factory=Lease)

    def lake(self) -> SnapshotStore:
        """Return the lake files are served from, or raise a 503 without one."""
        if self.store is None:
            raise unavailable()
        return self.store


def _iso(moment: datetime | None) -> str | None:
    return None if moment is None else moment.astimezone(UTC).isoformat()


def signed_files(
    store: SnapshotStore, folder: str, files: Sequence[FileEntry], seconds: int
) -> list[dict[str, Any]]:
    """Return file entries with a download URL valid for ``seconds``."""
    return [
        {**entry.to_dict(), "url": store.signed_url(folder + entry.name, seconds)}
        for entry in files
    ]


def snapshot_listing(
    store: SnapshotStore, root: str, spec: DatasetSpec, seconds: int
) -> dict[str, Any]:
    """Return what a client needs to rebuild a dataset from files.

    That is the latest full snapshot and every later delta, oldest first,
    with signed URLs, and the ``updated_since`` to sync from afterwards.
    """
    chain = rebuild_chain(store, root, spec.name)
    snapshots = [
        {
            "kind": manifest.kind,
            "snapshot_at": _iso(manifest.snapshot_at),
            "since": _iso(manifest.since),
            "format": SNAPSHOT_FORMAT,
            "compression": SNAPSHOT_COMPRESSION,
            "row_count": manifest.row_count,
            "tombstone_count": manifest.tombstone_count,
            "files": signed_files(
                store,
                snapshot_folder(root, spec.name, manifest.snapshot_at),
                manifest.files,
                seconds,
            ),
        }
        for manifest in chain
    ]
    return {
        "dataset": spec.name,
        "primary_key": list(spec.primary_key),
        "license": spec.license,
        "attribution": spec.attribution,
        "expires_in": seconds,
        "snapshots": snapshots,
        "sync_updated_since": _iso(chain[-1].snapshot_at) if chain else None,
    }


def job_document(
    job: ExportJob, store: SnapshotStore | None, root: str, seconds: int
) -> dict[str, Any]:
    """Return an export as the API shows it; files carry signed URLs once done."""
    files: list[dict[str, Any]] = []
    if job.status == "complete":
        if store is None:
            raise unavailable()
        folder = job_folder(root, job.id, job.attempts)
        files = signed_files(store, folder, job.files, seconds)
    return {
        "id": job.id,
        "dataset": job.dataset,
        "format": job.format,
        "filters": dict(job.filters),
        "status": job.status,
        "created_at": _iso(job.created_at),
        "started_at": _iso(job.started_at),
        "finished_at": _iso(job.finished_at),
        "as_of": _iso(job.as_of),
        "row_count": job.row_count,
        "files": files,
        "expires_in": seconds if files else None,
        "error": job.error,
    }
