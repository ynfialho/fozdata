"""``foz export-worker``: run the exports clients queued with ``POST /v1/exports``.

The worker waits on the Redis queue, claims the export in Postgres (so two
workers never run the same one) and writes its files to the lake the way
``foz snapshot`` does, in the export's format, under
``exports/jobs/{export_id}/``. When the queue is empty it still claims any
export left queued, so an id lost from Redis delays an export but never drops
it. A running export holds a lease, renewed as batches are written; if the
worker dies, the lease lapses and another worker runs the export again, in a
new folder, until its attempts run out. An export that fails is marked failed
with a short reason, does not count against the plan, and the worker moves
on; so does an error reaching Redis or Postgres, after a growing pause.
``--once`` runs every waiting export, then exits.
"""

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field

import asyncpg
import click
from foz_api.core.errors import ApiError
from foz_api.core.exports import (
    ExportJob,
    ExportQueue,
    ExportResult,
    Lease,
    claim_export,
    complete_export,
    fail_export,
    heartbeat_export,
    job_folder,
)
from foz_api.core.query import DatasetAccess, parse_filters
from foz_common.errors import FozError
from foz_common.settings import Settings
from foz_datasets.registry import DatasetRegistry
from redis.asyncio import Redis, from_url

from foz_cli.connections import create_pool
from foz_cli.snapshot import (
    MAX_FILE_BYTES,
    FileLake,
    Read,
    SnapshotError,
    Stores,
    Target,
    write_range,
)

POLL_SECONDS = 5.0
BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 60.0
HEARTBEATS_PER_LEASE = 4
NO_RESERVED: frozenset[str] = frozenset()
GENERIC_FAILURE = "The export failed; retry later or contact support."
_LOG = logging.getLogger(__name__)
RedisFactory = Callable[[], Redis]


class ExportRefusedError(FozError):
    """Raised when a queued export may no longer run, with a reason to show."""


class LeaseLostError(Exception):
    """Raised when another attempt took over an export this worker was running."""


@dataclass(frozen=True)
class WorkerConfig:
    """How a worker runs exports.

    The lease is renewed every ``lease.seconds / HEARTBEATS_PER_LEASE`` at
    most. After an error outside an export, the worker waits
    ``backoff_seconds``, doubling up to ``max_backoff_seconds``.
    """

    root: str
    lag_seconds: float
    max_file_bytes: int = MAX_FILE_BYTES
    poll_seconds: float = POLL_SECONDS
    lease: Lease = field(default_factory=Lease)
    backoff_seconds: float = BACKOFF_SECONDS
    max_backoff_seconds: float = MAX_BACKOFF_SECONDS


@dataclass(frozen=True)
class Worker:
    """What a worker reads and writes."""

    pool: asyncpg.Pool
    queue: ExportQueue
    lake: FileLake
    registry: DatasetRegistry
    config: WorkerConfig


async def run_export(worker: Worker, job: ExportJob) -> ExportResult:
    """Write one export's files to the lake; return what was written.

    The dataset is checked again: the registry may have changed since the
    export was queued.
    """
    try:
        spec = worker.registry.get(job.dataset)
    except KeyError as error:
        msg = f"Dataset {job.dataset} is no longer served."
        raise ExportRefusedError(msg) from error
    if not spec.redistributable:
        msg = f"Dataset {job.dataset} is not redistributable."
        raise ExportRefusedError(msg)
    types = await DatasetAccess(worker.pool, worker.registry).column_types(spec)
    try:
        conditions = parse_filters(spec, job.filters, types, NO_RESERVED)
    except ApiError as error:
        raise ExportRefusedError(error.problem.detail) from error
    config = worker.config
    target = Target(
        worker.lake,
        lambda _until: job_folder(config.root, job.id, job.attempts),
        job.format,
        config.max_file_bytes,
    )
    read = Read(spec, config.lag_seconds, live_only=True, conditions=conditions)
    async with worker.pool.acquire() as connection:
        written = await write_range(connection, read, target, heartbeat(worker, job))
    return ExportResult(written.until, written.rows, written.files)


def heartbeat(worker: Worker, job: ExportJob) -> Callable[[], Awaitable[None]]:
    """Return a beat that renews the export's lease, at most a few times a lease.

    It raises LeaseLostError once another attempt holds the export.
    """
    every = worker.config.lease.seconds / HEARTBEATS_PER_LEASE
    last = time.monotonic()

    async def beat() -> None:
        nonlocal last
        if time.monotonic() - last < every:
            return
        last = time.monotonic()
        if not await heartbeat_export(worker.pool, job):
            msg = f"export {job.id} attempt {job.attempts} lost its lease"
            raise LeaseLostError(msg)

    return beat


async def _record(worker: Worker, job: ExportJob, outcome: str | ExportResult) -> str:
    try:
        if isinstance(outcome, ExportResult):
            await complete_export(worker.pool, job, outcome)
        else:
            await fail_export(worker.pool, job, outcome)
    except Exception:
        _LOG.exception(
            "could not record the end of export %s; its lease will lapse", job.id
        )
        return "unrecorded"
    return "complete" if isinstance(outcome, ExportResult) else "failed"


async def process(worker: Worker, job: ExportJob) -> dict[str, object]:
    """Run a claimed export and record how it ended; return a log record.

    If the end cannot be recorded, the export keeps its lapsing lease and
    another attempt runs it later.
    """
    try:
        result = await run_export(worker, job)
    except LeaseLostError:
        _LOG.warning("export %s attempt %s lost its lease", job.id, job.attempts)
        return {"export": job.id, "status": "superseded"}
    except (ExportRefusedError, SnapshotError) as error:
        status = await _record(worker, job, str(error))
        return {"export": job.id, "status": status, "error": str(error)}
    except Exception:
        _LOG.exception("export %s failed", job.id)
        status = await _record(worker, job, GENERIC_FAILURE)
        return {"export": job.id, "status": status, "error": GENERIC_FAILURE}
    status = await _record(worker, job, result)
    return {
        "export": job.id,
        "status": status,
        "rows": result.row_count,
        "files": len(result.files),
    }


async def next_export(worker: Worker, wait: float) -> ExportJob | None:
    """Claim the next export: the one the queue names, else any waiting.

    Waiting exports are queued ones and running ones whose lease lapsed.
    """
    lease = worker.config.lease
    popped = await worker.queue.pop(wait)
    job = await claim_export(worker.pool, popped, lease) if popped else None
    return job or await claim_export(worker.pool, None, lease)


async def work(worker: Worker, *, once: bool) -> list[dict[str, object]]:
    """Run exports as they come; with ``once``, until none is waiting.

    An error outside an export (Redis or Postgres unreachable) is logged and
    retried after a growing pause; with ``once`` it ends the run instead.
    """
    records: list[dict[str, object]] = []
    wait = 0.0 if once else worker.config.poll_seconds
    pause = worker.config.backoff_seconds
    while True:
        try:
            job = await next_export(worker, wait)
        except Exception:
            if once:
                raise
            _LOG.exception("could not claim an export; retrying in %s s", pause)
            await asyncio.sleep(pause)
            pause = min(pause * 2, worker.config.max_backoff_seconds)
            continue
        pause = worker.config.backoff_seconds
        if job is None:
            if once:
                return records
            continue
        record = await process(worker, job)
        records.append(record)
        print(json.dumps(record), flush=True)


async def run_worker(
    stores: Stores, redis_factory: RedisFactory, config: WorkerConfig, *, once: bool
) -> list[dict[str, object]]:
    """Open the stores, run the worker, close the stores."""
    pool = await create_pool(stores.dsn(), min_size=1, max_size=2)
    redis = redis_factory()
    try:
        api = stores.api()
        worker = Worker(
            pool,
            ExportQueue(redis, api.redis_prefix),
            stores.lake(),
            stores.registry(),
            config,
        )
        return await work(worker, once=once)
    finally:
        await redis.aclose()
        await pool.close()


def redis_from_settings() -> Redis:
    """Return a client of the Valkey configured by FOZ_VALKEY_URL."""
    return from_url(Settings.load().valkey_url)


def export_worker_command(
    stores: Stores, redis_factory: RedisFactory = redis_from_settings
) -> click.Command:
    """Return the ``foz export-worker`` command."""

    @click.command(name="export-worker")
    @click.option("--once", is_flag=True, help="Run every queued export, then exit.")
    @click.option(
        "--max-file-bytes",
        type=click.IntRange(min=1),
        default=MAX_FILE_BYTES,
        show_default=True,
        help="Start a new file once one reaches this size.",
    )
    @click.option(
        "--poll-seconds",
        type=click.FloatRange(min=0.1),
        default=POLL_SECONDS,
        show_default=True,
        help="How long to wait on the queue before looking for stray exports.",
    )
    def export_worker(once: bool, max_file_bytes: int, poll_seconds: float) -> None:
        """Write queued exports to the lake."""
        api = stores.api()
        config = WorkerConfig(
            api.exports_root,
            api.sync_lag_seconds,
            max_file_bytes,
            poll_seconds,
            Lease(api.export_lease_seconds, api.export_max_attempts),
        )
        asyncio.run(run_worker(stores, redis_factory, config, once=once))

    return export_worker
