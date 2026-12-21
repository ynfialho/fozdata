"""``foz bench``: seeding, the k6 command, the verdict and the report.

k6 and the API server are replaced by fakes here; the seeding, the key and
the timed export run for real on a scratch database, Valkey and MinIO. The
real run is ``uv run foz bench`` against a bench database.
"""

import asyncio
import json
import shutil
from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from api_testing import scratch_database
from api_testing.exports import lake_root
from click.testing import CliRunner
from foz_api.settings import ApiSettings
from foz_cli import bench
from foz_cli.bench import (
    BenchError,
    K6Run,
    Runners,
    Targets,
    bench_command,
    k6_command,
    verdict,
)
from foz_cli.main import FozGroup
from foz_cli.snapshot import Stores
from foz_datasets.registry import load_registry
from foz_lake import LakeClient
from redis.asyncio import from_url

ROWS = 40
GOOD_SYNC = {
    "duration_seconds": 10,
    "iterations": 2000,
    "p95_ms": 12.5,
    "failed_rate": 0,
}


@pytest.fixture
def bench_db() -> Iterator[str]:
    with scratch_database() as url:
        yield url


def run_of(tmp_path: Path) -> K6Run:
    summary = tmp_path / "out" / "bench-k6.json"
    return K6Run("http://127.0.0.1:8123", "foz_test_x", 200, 10, 5, summary)


def test_verdict_checks_every_target() -> None:
    export = {"rows": ROWS, "seconds": 3.0}
    assert all(verdict(GOOD_SYNC, export, Targets(), ROWS).values())
    slow = verdict({**GOOD_SYNC, "p95_ms": 250}, export, Targets(), ROWS)
    assert slow == {
        "sync_rate": True,
        "sync_p95": False,
        "sync_errors": True,
        "export_rows": True,
        "export_time": True,
    }
    short = verdict({**GOOD_SYNC, "iterations": 1500}, export, Targets(), ROWS)
    assert short["sync_rate"] is False
    late = verdict(GOOD_SYNC, {"rows": ROWS - 1, "seconds": 130}, Targets(), ROWS)
    assert (late["export_rows"], late["export_time"]) == (False, False)


def test_k6_runs_locally_or_in_its_image(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run = run_of(tmp_path)
    script = Path("bench/sync.js")
    tools = {"k6": "/usr/bin/k6", "docker": "/usr/bin/docker"}
    monkeypatch.setattr(shutil, "which", tools.get)
    local = k6_command(run, script)
    assert local[:3] == ["/usr/bin/k6", "run", "--quiet"]
    assert "BASE_URL=http://127.0.0.1:8123" in local
    assert local[-1] == str(script)
    del tools["k6"]
    image = k6_command(run, script)
    assert image[0] == "/usr/bin/docker"
    assert "BASE_URL=http://host.docker.internal:8123" in image
    assert "OUTPUT=/out/bench-k6.json" in image
    assert image[-1] == "/bench/sync.js"
    del tools["docker"]
    with pytest.raises(BenchError, match="install k6"):
        k6_command(run, script)


@contextmanager
def fake_server(workers: int, environment: Mapping[str, str]) -> Generator[str]:
    assert workers >= 1
    assert environment["FOZ_API_REDIS_PREFIX"].endswith(":")
    yield "http://127.0.0.1:8123"


def fake_k6(sync: dict[str, Any], code: int = 0) -> Any:
    def run(k6: K6Run) -> int:
        assert k6.key.startswith("foz_test_")
        assert k6.span_seconds == 1
        k6.summary.write_text(json.dumps(sync), "utf-8")
        return code

    return run


def invoke(
    url: str,
    redis_url: str,
    lake: LakeClient,
    output: Path,
    runners: Runners,
) -> Any:
    api = ApiSettings.load(env_file=None).model_copy(
        update={"exports_root": lake_root(), "sync_lag_seconds": 0}
    )
    stores = Stores(
        dsn=lambda: url, lake=lambda: lake, registry=load_registry, api=lambda: api
    )
    command = bench_command(
        stores, lambda: from_url(redis_url), lambda: "America/Sao_Paulo", runners
    )
    return CliRunner().invoke(
        FozGroup(commands={"bench": command}),
        [
            "bench",
            "--rows",
            str(ROWS),
            "--duration-seconds",
            "10",
            "--output",
            str(output),
        ],
    )


def test_a_bench_run_seeds_times_an_export_and_writes_the_report(
    bench_db: str, redis_url: str, exports_lake: LakeClient, tmp_path: Path
) -> None:
    output = tmp_path / "bench.json"
    runners = Runners(server=fake_server, k6=fake_k6(GOOD_SYNC))
    result = invoke(bench_db, redis_url, exports_lake, output, runners)
    assert result.exit_code == 0, result.output
    report = json.loads(output.read_text("utf-8"))
    assert report["passed"] is True
    assert report["rows"] == ROWS
    assert report["export"]["rows"] == ROWS
    assert report["export"]["format"] == "parquet"
    assert report["sync"]["p95_ms"] == GOOD_SYNC["p95_ms"]
    assert report["environment"]["cpus"] >= 1
    asyncio.run(_stray_export(bench_db))
    again = invoke(bench_db, redis_url, exports_lake, output, runners)
    assert again.exit_code == 0, again.output
    assert asyncio.run(_stray_status(bench_db)) == "queued"
    assert asyncio.run(_count(bench_db)) == ROWS
    assert asyncio.run(_live_keys(bench_db)) == 0
    assert asyncio.run(_bench_plan_history(bench_db)) is True


def test_a_missed_target_exits_1(
    bench_db: str, redis_url: str, exports_lake: LakeClient, tmp_path: Path
) -> None:
    output = tmp_path / "bench.json"
    slow = {**GOOD_SYNC, "p95_ms": 900.0}
    runners = Runners(server=fake_server, k6=fake_k6(slow, code=99))
    result = invoke(bench_db, redis_url, exports_lake, output, runners)
    assert result.exit_code == 1
    report = json.loads(output.read_text("utf-8"))
    assert report["passed"] is False
    assert report["checks"]["sync_p95"] is False


def test_k6_that_crashes_is_an_error(
    bench_db: str, redis_url: str, exports_lake: LakeClient, tmp_path: Path
) -> None:
    runners = Runners(server=fake_server, k6=lambda _run: 2)
    result = invoke(bench_db, redis_url, exports_lake, tmp_path / "b.json", runners)
    assert result.exit_code == 1
    assert "k6 failed with exit code 2" in result.output


def test_the_bench_never_seeds_a_table_with_real_rows(
    bench_db: str, redis_url: str, exports_lake: LakeClient, tmp_path: Path
) -> None:
    asyncio.run(_real_row(bench_db))
    runners = Runners(server=fake_server, k6=fake_k6(GOOD_SYNC))
    result = invoke(bench_db, redis_url, exports_lake, tmp_path / "b.json", runners)
    assert result.exit_code == 1
    assert "not bench rows" in result.output


async def _count(url: str) -> int:
    connection = await asyncpg.connect(url)
    try:
        return int(await connection.fetchval("SELECT count(*) FROM gold.awards"))
    finally:
        await connection.close()


STRAY = "exp_stray"


async def _stray_export(url: str) -> None:
    connection = await asyncpg.connect(url)
    try:
        await connection.execute(
            "INSERT INTO billing.exports (id, account_id, dataset, format, created_at) "
            "SELECT $1, min(id), 'awards', 'parquet', now() - interval '1 day' "
            "FROM billing.accounts",
            STRAY,
        )
    finally:
        await connection.close()


async def _stray_status(url: str) -> str:
    connection = await asyncpg.connect(url)
    try:
        return str(
            await connection.fetchval(
                "SELECT status FROM billing.exports WHERE id = $1", STRAY
            )
        )
    finally:
        await connection.close()


async def _bench_plan_history(url: str) -> bool:
    connection = await asyncpg.connect(url)
    try:
        return bool(
            await connection.fetchval(
                "SELECT history FROM billing.plans WHERE id = $1", bench.BENCH_PLAN
            )
        )
    finally:
        await connection.close()


async def _live_keys(url: str) -> int:
    connection = await asyncpg.connect(url)
    try:
        return int(
            await connection.fetchval(
                "SELECT count(*) FROM billing.api_keys WHERE revoked_at IS NULL"
            )
        )
    finally:
        await connection.close()


async def _real_row(url: str) -> None:
    connection = await asyncpg.connect(url)
    try:
        spec = load_registry().get("awards")
        await bench.seed(connection, spec, 1)
        await connection.execute("UPDATE gold.awards SET source_name = 'pncp'")
    finally:
        await connection.close()
