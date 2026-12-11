"""``lume export-worker``: run the exports clients queued with ``POST /v1/exports``.

The worker waits on the Redis queue, claims the export in Postgres (so two
workers never run the same one) and writes its files to the lake the way
``lume snapshot`` does, in the export's format, under
``exports/jobs/{export_id}/``. When the queue is empty it still claims any
export left queued, so an id lost from Redis delays an export but never drops
it. An export that fails is marked failed with a short reason, does not count
against the plan, and the worker moves on. ``--once`` runs every queued
export, then exits.
"""

import asyncio
import json
import logging
from collections.abc import Callable
from dataclasses import dataclass

import asyncpg
import click
from lume_api.core.errors import ApiError
from lume_api.core.exports import (
    ExportJob,
    ExportQueue,
    ExportResult,
    claim_export,
    complete_export,
    fail_export,
    job_folder,
)
from lume_api.core.query import DatasetAccess, parse_filters
from lume_common.settings import Settings
from lume_datasets.registry import DatasetRegistry
from redis.asyncio import Redis, from_url

from lume_cli.snapshot import (
    MAX_FILE_BYTES,
    FileLake,
    Read,
    SnapshotError,
    Stores,
    Target,
    write_range,
)

POLL_SECONDS = 5.0
NO_RESERVED: frozenset[str] = frozenset()
GENERIC_FAILURE = "The export failed; retry later or contact support."
_LOG = logging.getLogger(__name__)
RedisFactory = Callable[[], Redis]


class ExportRefusedError(Exception):
    """Raised when a queued export may no longer run, with a reason to show."""


@dataclass(frozen=True)
class WorkerConfig:
    """How a worker runs exports."""

    root: str
    lag_seconds: float
    max_file_bytes: int = MAX_FILE_BYTES
    poll_seconds: float = POLL_SECONDS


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
        lambda _until: job_folder(config.root, job.id),
        job.format,
        config.max_file_bytes,
    )
    read = Read(spec, config.lag_seconds, live_only=True, conditions=conditions)
    async with worker.pool.acquire() as connection:
        written = await write_range(connection, read, target)
    return ExportResult(written.until, written.rows, written.files)


async def process(worker: Worker, job: ExportJob) -> dict[str, object]:
    """Run a claimed export and record how it ended; return a log record."""
    try:
        result = await run_export(worker, job)
    except (ExportRefusedError, SnapshotError) as error:
        await fail_export(worker.pool, job.id, str(error))
        return {"export": job.id, "status": "failed", "error": str(error)}
    except Exception:
        _LOG.exception("export %s failed", job.id)
        await fail_export(worker.pool, job.id, GENERIC_FAILURE)
        return {"export": job.id, "status": "failed", "error": GENERIC_FAILURE}
    await complete_export(worker.pool, job.id, result)
    return {
        "export": job.id,
        "status": "complete",
        "rows": result.row_count,
        "files": len(result.files),
    }


async def next_export(worker: Worker, wait: float) -> ExportJob | None:
    """Claim the next export: the one the queue names, else any left queued."""
    popped = await worker.queue.pop(wait)
    job = await claim_export(worker.pool, popped) if popped else None
    return job or await claim_export(worker.pool)


async def work(worker: Worker, *, once: bool) -> list[dict[str, object]]:
    """Run exports as they come; with ``once``, until none is queued."""
    records: list[dict[str, object]] = []
    wait = 0.0 if once else worker.config.poll_seconds
    while True:
        job = await next_export(worker, wait)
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
    pool = await asyncpg.create_pool(stores.dsn(), min_size=1, max_size=2)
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
    """Return a client of the Valkey configured by LUME_VALKEY_URL."""
    return from_url(Settings.load().valkey_url)


def export_worker_command(
    stores: Stores, redis_factory: RedisFactory = redis_from_settings
) -> click.Command:
    """Return the ``lume export-worker`` command."""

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
            api.exports_root, api.sync_lag_seconds, max_file_bytes, poll_seconds
        )
        asyncio.run(run_worker(stores, redis_factory, config, once=once))

    return export_worker
