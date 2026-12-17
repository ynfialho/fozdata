"""``foz bench``: measure the API performance target and record it.

The target (plan, "Meta de desempenho"): 200 req/s on ``/v1/datasets/awards``
walked by cursor with p95 under 200 ms, and an export of one million rows in
under two minutes. The bench:

1. seeds ``gold.awards`` with synthetic rows up to ``--rows`` (only in a
   database whose ``gold.awards`` holds nothing but bench rows, so point
   FOZ_DATABASE_URL at a bench database);
2. issues a key on a ``bench`` plan whose limits are far above the target;
3. starts the API with uvicorn (``--workers``) and runs the k6 scenario
   ``bench/sync.js`` against it, with a local k6 or the grafana/k6 image;
4. queues a Parquet export of every row and runs the export worker on it,
   timed from queueing to complete. The registry marks no dataset
   redistributable yet, so the export runs over a copy of the awards entry
   that is: the same worker code, outside the API's licence check;
5. writes the numbers and the verdict to ``.verify/bench.json`` and exits 1
   if any target is missed.
"""

import asyncio
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Generator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import click
from foz_api.core.auth import PostgresKeyStore, Principal, create_key, hash_key
from foz_api.core.exports import (
    ExportQueue,
    ExportRequest,
    Exports,
    claim_export,
    create_export,
    find_export,
)
from foz_api.migrations import migrate
from foz_api.settings import ApiSettings
from foz_datasets.registry import DatasetRegistry, DatasetSpec

from foz_cli.export_worker import RedisFactory, Worker, WorkerConfig, process
from foz_cli.snapshot import FileLake, Stores

DATASET = "awards"
TARGET_RATE = 200
TARGET_P95_MS = 200.0
TARGET_EXPORT_SECONDS = 120.0
MAX_FAILED_RATE = 0.01
RATE_TOLERANCE = 0.99
DEFAULT_ROWS = 1_000_000
DEFAULT_DURATION_SECONDS = 60
DEFAULT_WORKERS = 2
ROWS_PER_SPAN_SECOND = 1000
SEED_START = "2026-01-01T00:00:00+00:00"
BENCH_SOURCE = "bench"
BENCH_PLAN = "bench"
BENCH_ACCOUNT = "foz-bench"
BENCH_RATE = 100_000
OUTPUT = Path(".verify/bench.json")
K6_SUMMARY = "bench-k6.json"
K6_SCRIPT = Path("bench/sync.js")
K6_IMAGE = "grafana/k6:latest"
DOCKER_HOST = "host.docker.internal"
LOCAL_HOST = "127.0.0.1"
K6_THRESHOLDS_FAILED = 99
SHUTDOWN_SECONDS = 30
_TYPES = {
    "item_no": "integer",
    "result_no": "integer",
    "quantity": "numeric",
    "unit_price": "numeric",
    "total_value": "numeric",
    "discount_percent": "numeric",
}
_FOREIGN_ROWS = """
SELECT EXISTS (
    SELECT 1 FROM gold.awards WHERE source_name IS DISTINCT FROM 'bench'
)
"""
_SEED = """
INSERT INTO gold.awards (
    procurement_id, item_no, supplier_cnpj, buyer_cnpj, result_no,
    supplier_name, supplier_size, description, quantity, unit_price,
    total_value, discount_percent, awarded_at, uf, status_name,
    source_updated_at, source_name, source_record_id, run_id,
    row_id, updated_at
)
SELECT
    'bench' || lpad(g::text, 10, '0'), 1, lpad((g % 100000)::text, 14, '0'),
    '11444777000161', 1, 'Supplier ' || (g % 1000), 'ME',
    'Synthetic item ' || g, (g % 50) + 1, round((g % 1000) / 7.0, 4),
    (g % 1000) * 3.5, 0, $3::timestamptz + g * interval '1 minute', 'SP',
    'Homologado', $3::timestamptz, 'bench',
    'bench' || lpad(g::text, 10, '0') || '#1#1', 'bench',
    $4::bigint + g, $3::timestamptz + (g / $5) * interval '1 second'
FROM generate_series($1::bigint, $2::bigint) AS g
"""
_BENCH_PLAN = """
INSERT INTO billing.plans (
    id, name, requests_per_second, burst, records_per_month,
    exports_per_month, snapshots, tier, history
) VALUES (
    $1, 'Bench', $2::double precision, $2::integer, NULL, NULL, true, 'scale', true
)
ON CONFLICT (id) DO NOTHING
"""
_REVOKE = "UPDATE billing.api_keys SET revoked_at = now() WHERE id = $1"


class BenchError(Exception):
    """Raised when the bench cannot run as asked."""


@dataclass(frozen=True)
class Targets:
    """What the bench must reach."""

    rate: int = TARGET_RATE
    p95_ms: float = TARGET_P95_MS
    export_seconds: float = TARGET_EXPORT_SECONDS
    failed_rate: float = MAX_FAILED_RATE


@dataclass(frozen=True)
class BenchOptions:
    """How one bench run is set up."""

    rows: int = DEFAULT_ROWS
    duration_seconds: int = DEFAULT_DURATION_SECONDS
    workers: int = DEFAULT_WORKERS
    output: Path = OUTPUT
    targets: Targets = field(default_factory=Targets)


def _create_table(spec: DatasetSpec) -> str:
    columns = ", ".join(
        f"{name} {'timestamptz' if name.endswith('_at') else _TYPES.get(name, 'text')}"
        for name in spec.fields
    )
    return (
        f"CREATE TABLE IF NOT EXISTS gold.awards ({columns}, row_id bigint NOT NULL, "
        "updated_at timestamptz NOT NULL, deleted_at timestamptz);"
        "CREATE INDEX IF NOT EXISTS awards_bench_cursor ON gold.awards "
        "(updated_at, row_id);"
        "CREATE UNIQUE INDEX IF NOT EXISTS awards_bench_key ON gold.awards "
        "(procurement_id, item_no, supplier_cnpj);"
    )


async def seed(connection: asyncpg.Connection, spec: DatasetSpec, rows: int) -> int:
    """Top ``gold.awards`` up to ``rows`` synthetic rows; return how many it has.

    Raises BenchError if the table holds rows the bench did not write.
    """
    await connection.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await connection.execute(_create_table(spec))
    if await connection.fetchval(_FOREIGN_ROWS):
        msg = (
            "gold.awards holds rows that are not bench rows; point "
            "FOZ_DATABASE_URL at a database for the bench"
        )
        raise BenchError(msg)
    present = int(await connection.fetchval("SELECT count(*) FROM gold.awards"))
    if present < rows:
        top = int(
            await connection.fetchval(
                "SELECT coalesce(max(row_id), 0) FROM gold.awards"
            )
        )
        await connection.execute(
            _SEED,
            present + 1,
            rows,
            datetime.fromisoformat(SEED_START),
            top - present,
            ROWS_PER_SPAN_SECOND,
        )
        await connection.execute("ANALYZE gold.awards")
    return max(present, rows)


@dataclass(frozen=True)
class BenchKey:
    """The key the bench calls the API with."""

    key: str
    key_id: int


async def bench_key(connection: asyncpg.Connection) -> BenchKey:
    """Apply billing migrations and issue a key on the bench plan."""
    await migrate(connection)
    await connection.execute(_BENCH_PLAN, BENCH_PLAN, BENCH_RATE)
    issued = await create_key(connection, BENCH_ACCOUNT, BENCH_PLAN, "test")
    return BenchKey(issued.key, issued.key_id)


@dataclass(frozen=True)
class Prepared:
    """What preparing the bench produced."""

    key: BenchKey
    rows: int


async def prepare(dsn: str, spec: DatasetSpec, rows: int) -> Prepared:
    """Seed the dataset and issue the bench key."""
    connection = await asyncpg.connect(dsn)
    try:
        present = await seed(connection, spec, rows)
        return Prepared(await bench_key(connection), present)
    finally:
        await connection.close()


async def revoke(dsn: str, key_id: int) -> None:
    """Revoke the bench key."""
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(_REVOKE, key_id)
    finally:
        await connection.close()


def free_port() -> int:
    """Return a TCP port nothing listens on now."""
    with socket.socket() as probe:
        probe.bind((LOCAL_HOST, 0))
        return int(probe.getsockname()[1])


ServerFactory = Callable[[int, Mapping[str, str]], AbstractContextManager[str]]


@contextmanager
def uvicorn_server(workers: int, environment: Mapping[str, str]) -> Generator[str]:
    """Run the API with uvicorn on a free local port; yield its base URL."""
    port = free_port()
    command = [
        sys.executable,
        "-m",
        "uvicorn",
        "foz_api.http.server:create_app_from_settings",
        "--factory",
        "--host",
        LOCAL_HOST,
        "--port",
        str(port),
        "--workers",
        str(workers),
        "--no-access-log",
        "--log-level",
        "warning",
    ]
    server = subprocess.Popen(command, env={**os.environ, **environment})  # noqa: S603
    try:
        yield f"http://{LOCAL_HOST}:{port}"
    finally:
        server.terminate()
        try:
            server.wait(timeout=SHUTDOWN_SECONDS)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()


@dataclass(frozen=True)
class K6Run:
    """One run of the k6 scenario."""

    base_url: str
    key: str
    rate: int
    duration_seconds: int
    span_seconds: int
    summary: Path


K6Runner = Callable[[K6Run], int]


def _variables(run: K6Run, base_url: str, output: str) -> list[str]:
    values = {
        "BASE_URL": base_url,
        "API_KEY": run.key,
        "RATE": str(run.rate),
        "DURATION_SECONDS": str(run.duration_seconds),
        "SPAN_SECONDS": str(run.span_seconds),
        "START": SEED_START,
        "OUTPUT": output,
    }
    return [
        item for name, value in values.items() for item in ("-e", f"{name}={value}")
    ]


def k6_command(run: K6Run, script: Path) -> list[str]:
    """Return the command that runs the scenario: local k6, else its image."""
    local = shutil.which("k6")
    if local is not None:
        return [
            local,
            "run",
            "--quiet",
            *_variables(run, run.base_url, str(run.summary)),
            str(script),
        ]
    docker = shutil.which("docker")
    if docker is None:
        msg = "install k6, or docker to run the grafana/k6 image"
        raise BenchError(msg)
    parts = urlsplit(run.base_url)
    inside = urlunsplit(parts._replace(netloc=f"{DOCKER_HOST}:{parts.port}"))
    return [
        docker,
        "run",
        "--rm",
        f"--add-host={DOCKER_HOST}:host-gateway",
        "-v",
        f"{script.parent.resolve()}:/bench:ro",
        "-v",
        f"{run.summary.parent.resolve()}:/out",
        K6_IMAGE,
        "run",
        "--quiet",
        *_variables(run, inside, f"/out/{run.summary.name}"),
        f"/bench/{script.name}",
    ]


def run_k6(run: K6Run) -> int:
    """Run the k6 scenario and return its exit code."""
    command = k6_command(run, K6_SCRIPT)
    return subprocess.run(command, check=False).returncode  # noqa: S603


def redistributable_copy(spec: DatasetSpec) -> DatasetRegistry:
    """Return a registry of one dataset that may leave as files, for timing."""
    return DatasetRegistry([spec.model_copy(update={"redistributable": True})])


@dataclass(frozen=True)
class ExportRun:
    """Where the timed export runs."""

    dsn: str
    redis: RedisFactory
    lake: FileLake
    api: ApiSettings
    timezone: str


async def time_export(run: ExportRun, spec: DatasetSpec, key: str) -> dict[str, Any]:
    """Record a Parquet export of the whole dataset, run it and time it.

    Only this export is claimed and run, whatever else waits in the database.
    """
    pool = await asyncpg.create_pool(run.dsn, min_size=1, max_size=2)
    redis = run.redis()
    try:
        principal = await PostgresKeyStore(pool).resolve(hash_key(key))
        registry = redistributable_copy(spec)
        queue = ExportQueue(redis, run.api.redis_prefix)
        exports = Exports(pool, queue, run.lake, run.api.exports_root, run.timezone)
        started = time.perf_counter()
        job = await create_export(
            pool,
            cast("Principal", principal),
            ExportRequest(registry.get(spec.name), "parquet"),
            exports,
        )
        config = WorkerConfig(run.api.exports_root, run.api.sync_lag_seconds)
        claimed = await claim_export(pool, job.id, config.lease)
        if claimed is None:
            msg = f"the timed export {job.id} could not be claimed"
            raise BenchError(msg)
        await process(Worker(pool, queue, run.lake, registry, config), claimed)
        seconds = time.perf_counter() - started
        done = await find_export(pool, job.id)
    finally:
        await redis.aclose()
        await pool.close()
    if done is None or done.status != "complete":
        msg = f"the timed export did not complete: {done}"
        raise BenchError(msg)
    return {
        "export_id": done.id,
        "format": done.format,
        "rows": done.row_count,
        "files": len(done.files),
        "bytes": sum(entry.size for entry in done.files),
        "seconds": round(seconds, 3),
    }


def verdict(
    sync: Mapping[str, Any], export: Mapping[str, Any], targets: Targets, rows: int
) -> dict[str, bool]:
    """Return which targets were met."""
    planned = targets.rate * float(sync["duration_seconds"])
    return {
        "sync_rate": float(sync["iterations"]) >= planned * RATE_TOLERANCE,
        "sync_p95": float(sync["p95_ms"]) < targets.p95_ms,
        "sync_errors": float(sync["failed_rate"]) < targets.failed_rate,
        "export_rows": int(export["rows"]) >= rows,
        "export_time": float(export["seconds"]) < targets.export_seconds,
    }


def environment() -> dict[str, Any]:
    """Return what the numbers were measured on."""
    return {
        "platform": platform.platform(),
        "machine": platform.machine(),
        "cpus": os.cpu_count(),
        "python": platform.python_version(),
    }


@dataclass(frozen=True)
class Runners:
    """The processes the bench starts; tests replace them."""

    server: ServerFactory = uvicorn_server
    k6: K6Runner = run_k6


@dataclass(frozen=True)
class Bench:
    """Everything one bench run needs."""

    stores: Stores
    redis: RedisFactory
    timezone: str
    options: BenchOptions
    runners: Runners = field(default_factory=Runners)


def _load_summary(path: Path, code: int) -> dict[str, Any]:
    if not path.is_file():
        msg = f"k6 exited with {code} and wrote no summary at {path}"
        raise BenchError(msg)
    return cast("dict[str, Any]", json.loads(path.read_text("utf-8")))


def run_bench(bench: Bench) -> dict[str, Any]:
    """Run the bench and return its report; the caller writes it."""
    options = bench.options
    spec = bench.stores.registry().get(DATASET)
    dsn = bench.stores.dsn()
    base_api = bench.stores.api()
    prefix = f"{base_api.redis_prefix}bench:{uuid.uuid4().hex[:12]}:"
    api = base_api.model_copy(update={"redis_prefix": prefix})
    prepared = asyncio.run(prepare(dsn, spec, options.rows))
    summary_path = options.output.parent / K6_SUMMARY
    summary_path.parent.mkdir(parents=True, exist_ok=True)
    summary_path.unlink(missing_ok=True)
    try:
        with bench.runners.server(
            options.workers, {"FOZ_API_REDIS_PREFIX": prefix}
        ) as url:
            code = bench.runners.k6(
                K6Run(
                    url,
                    prepared.key.key,
                    options.targets.rate,
                    options.duration_seconds,
                    max(1, prepared.rows // ROWS_PER_SPAN_SECOND),
                    summary_path,
                )
            )
        if code not in {0, K6_THRESHOLDS_FAILED}:
            msg = f"k6 failed with exit code {code}"
            raise BenchError(msg)
        sync = _load_summary(summary_path, code)
        export_run = ExportRun(
            dsn, bench.redis, bench.stores.lake(), api, bench.timezone
        )
        export = asyncio.run(time_export(export_run, spec, prepared.key.key))
    finally:
        asyncio.run(revoke(dsn, prepared.key.key_id))
    checks = verdict(sync, export, options.targets, options.rows)
    return {
        "measured_at": datetime.now(UTC).isoformat(),
        "targets": asdict(options.targets),
        "rows": prepared.rows,
        "workers": options.workers,
        "sync": sync,
        "export": export,
        "checks": checks,
        "passed": all(checks.values()),
        "environment": environment(),
    }


def bench_command(
    stores: Stores,
    redis: RedisFactory,
    timezone: Callable[[], str],
    runners: Runners | None = None,
) -> click.Command:
    """Return the ``foz bench`` command."""

    @click.command(name="bench")
    @click.option(
        "--rows",
        type=click.IntRange(min=1),
        default=DEFAULT_ROWS,
        show_default=True,
        help="Synthetic awards rows to seed.",
    )
    @click.option(
        "--duration-seconds",
        type=click.IntRange(min=1),
        default=DEFAULT_DURATION_SECONDS,
        show_default=True,
        help="How long k6 sends requests.",
    )
    @click.option(
        "--rate",
        type=click.IntRange(min=1),
        default=TARGET_RATE,
        show_default=True,
        help="Requests per second k6 sends.",
    )
    @click.option(
        "--workers",
        type=click.IntRange(min=1),
        default=DEFAULT_WORKERS,
        show_default=True,
        help="uvicorn worker processes.",
    )
    @click.option(
        "--output",
        type=click.Path(dir_okay=False, path_type=Path),
        default=OUTPUT,
        show_default=True,
        help="Where the report is written.",
    )
    def bench(
        rows: int, duration_seconds: int, rate: int, workers: int, output: Path
    ) -> None:
        """Measure sync throughput and export time against the API target."""
        options = BenchOptions(
            rows, duration_seconds, workers, output, replace(Targets(), rate=rate)
        )
        try:
            report = run_bench(
                Bench(stores, redis, timezone(), options, runners or Runners())
            )
        except BenchError as error:
            raise click.ClickException(str(error)) from error
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + "\n", "utf-8")
        print(
            json.dumps(
                {
                    "passed": report["passed"],
                    "checks": report["checks"],
                    "sync_p95_ms": report["sync"]["p95_ms"],
                    "export_seconds": report["export"]["seconds"],
                    "output": str(output),
                }
            ),
            flush=True,
        )
        if not report["passed"]:
            raise SystemExit(1)

    return bench
