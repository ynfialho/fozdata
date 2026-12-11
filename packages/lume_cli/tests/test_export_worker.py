"""T15: ``POST /v1/exports`` through the Redis queue to files in the lake."""

import asyncio
import gzip
import json
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Any

import asyncpg
import pytest
from api_testing import call, post_json
from api_testing.exports import (
    FileApi,
    file_api,
    file_plan,
    lake_root,
    redistributable,
)
from api_testing.parquet import read_parquet
from api_testing.stack import Stack
from click.testing import CliRunner
from lume_api.core.exports import (
    ExportQueue,
    ExportRequest,
    Exports,
    create_export,
    find_export,
    job_folder,
)
from lume_api.settings import ApiSettings
from lume_cli.export_worker import (
    GENERIC_FAILURE,
    Worker,
    WorkerConfig,
    export_worker_command,
    work,
)
from lume_cli.snapshot import Stores
from lume_datasets.registry import SYNC_COLUMNS, DatasetRegistry, load_registry
from lume_lake import LakeClient
from redis.asyncio import Redis, from_url

pytestmark = pytest.mark.anyio

LONG_AGO = datetime(2026, 1, 1, tzinfo=UTC)
HOUR_SECONDS = 3600
ROWS = 30
ELSEWHERE = 5
LIVE_IN_SP = ROWS - ELSEWHERE - 1


async def queue_export(stack: Stack, key: str, body: dict[str, Any]) -> str:
    reply = await post_json(stack.app, "/v1/exports", key, body)
    assert reply.status == HTTPStatus.ACCEPTED, reply.body
    return str(reply.json()["id"])


async def seeded(stack: Stack, lake: LakeClient) -> FileApi:
    await stack.pool.execute(
        "UPDATE billing.exports SET status = 'failed' WHERE status = 'queued'"
    )
    api = await file_api(stack, redistributable("awards"), lake, lake_root())
    await api.gold.insert_awards(ROWS, LONG_AGO)
    await stack.pool.execute(
        "UPDATE gold.awards SET uf = 'RJ' WHERE procurement_id < 'p000005'"
    )
    await stack.pool.execute(
        "UPDATE gold.awards SET deleted_at = now() WHERE procurement_id = 'p000010'"
    )
    return api


def worker_of(
    api: FileApi, lake: Any, registry: DatasetRegistry | None = None
) -> Worker:
    exports = api.exports
    config = WorkerConfig(exports.root, 0)
    return Worker(
        exports.pool, exports.queue, lake, registry or api.gold.registry, config
    )


async def test_a_parquet_export_runs_and_its_files_are_signed(
    stack: Stack, exports_lake: LakeClient
) -> None:
    api = await seeded(stack, exports_lake)
    issued = await stack.key("scale")
    export_id = await queue_export(
        stack, issued.key, {"dataset": "awards", "filters": {"uf": "SP"}}
    )
    records = await work(worker_of(api, exports_lake), once=True)
    assert records == [
        {"export": export_id, "status": "complete", "rows": LIVE_IN_SP, "files": 1}
    ]
    reply = await call(stack.app, f"/v1/exports/{export_id}", key=issued.key)
    job = reply.json()
    assert job["status"] == "complete"
    assert job["row_count"] == LIVE_IN_SP
    assert job["as_of"] is not None
    assert job["expires_in"] == HOUR_SECONDS
    (entry,) = job["files"]
    assert "X-Amz-Signature=" in entry["url"]
    folder = job_folder(api.exports.root, export_id)
    table = read_parquet(exports_lake.get_bytes(folder + entry["name"]))
    rows = table.to_pylist()
    spec = api.gold.registry.get("awards")
    assert table.column_names == [*spec.fields, *SYNC_COLUMNS]
    assert {row["uf"] for row in rows} == {"SP"}
    assert all(row["deleted_at"] is None for row in rows)
    assert len(rows) == LIVE_IN_SP
    assert await stack.redis.llen(api.exports.queue.key) == 0


async def test_an_ndjson_export_writes_gzip_lines(
    stack: Stack, exports_lake: LakeClient
) -> None:
    api = await seeded(stack, exports_lake)
    issued = await stack.key("scale")
    export_id = await queue_export(
        stack,
        issued.key,
        {"dataset": "awards", "format": "ndjson", "filters": {"uf": "RJ"}},
    )
    await work(worker_of(api, exports_lake), once=True)
    job = await find_export(stack.pool, export_id)
    assert job is not None
    assert job.status == "complete"
    (entry,) = job.files
    assert entry.name.endswith(".ndjson.gz")
    raw = exports_lake.get_bytes(job_folder(api.exports.root, export_id) + entry.name)
    lines = [json.loads(line) for line in gzip.decompress(raw).splitlines()]
    assert len(lines) == ELSEWHERE
    assert {line["uf"] for line in lines} == {"RJ"}
    assert "internal_note" not in lines[0]


async def test_a_dataset_withdrawn_after_queueing_fails_and_does_not_count(
    stack: Stack, exports_lake: LakeClient
) -> None:
    api = await seeded(stack, exports_lake)
    plan = await file_plan(stack, exports=1, snapshots=False)
    issued = await stack.key(plan)
    export_id = await queue_export(stack, issued.key, {"dataset": "awards"})
    records = await work(worker_of(api, exports_lake, load_registry()), once=True)
    assert records[0]["status"] == "failed"
    job = await find_export(stack.pool, export_id)
    assert job is not None
    assert job.status == "failed"
    assert job.error == "Dataset awards is not redistributable."
    shown = await call(stack.app, f"/v1/exports/{export_id}", key=issued.key)
    assert shown.json()["files"] == []
    await queue_export(stack, issued.key, {"dataset": "awards"})


class BrokenLake:
    def __init__(self, lake: LakeClient) -> None:
        self.inner = lake

    def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
        del key, chunks
        msg = "lake is down"
        raise OSError(msg)

    def put_bytes(self, key: str, data: bytes) -> None:
        self.inner.put_bytes(key, data)

    def list(self, prefix: str) -> Sequence[str]:
        return self.inner.list(prefix)

    def get_bytes(self, key: str) -> bytes:
        return self.inner.get_bytes(key)

    def signed_url(self, key: str, ttl_s: int) -> str:
        return self.inner.signed_url(key, ttl_s)


async def test_an_unexpected_error_fails_the_export_with_a_generic_reason(
    stack: Stack, exports_lake: LakeClient
) -> None:
    api = await seeded(stack, exports_lake)
    issued = await stack.key("scale")
    export_id = await queue_export(stack, issued.key, {"dataset": "awards"})
    await work(worker_of(api, BrokenLake(exports_lake)), once=True)
    job = await find_export(stack.pool, export_id)
    assert job is not None
    assert (job.status, job.error) == ("failed", GENERIC_FAILURE)


async def test_an_export_missing_from_the_queue_still_runs(
    stack: Stack, exports_lake: LakeClient
) -> None:
    api = await seeded(stack, exports_lake)
    issued = await stack.key("scale")
    principal = await stack.app.state.services.authenticator.authenticate(
        f"Bearer {issued.key}"
    )
    spec = api.gold.registry.get("awards")
    job = await create_export(
        stack.pool, principal, ExportRequest(spec, "parquet"), api.exports
    )
    await work(worker_of(api, exports_lake), once=True)
    done = await find_export(stack.pool, job.id)
    assert done is not None
    assert done.status == "complete"
    assert await api.exports.queue.pop(0) is None


def test_the_command_runs_queued_exports_once(
    billing_db: str, redis_url: str, exports_lake: LakeClient
) -> None:
    root = lake_root()
    prefix = f"lume_test_worker_{root.split('/')[-2][:8]}:"
    export_id = asyncio.run(_queued(billing_db, redis_url, prefix, exports_lake))
    api = ApiSettings.load(env_file=None).model_copy(
        update={"exports_root": root, "sync_lag_seconds": 0, "redis_prefix": prefix}
    )
    stores = Stores(
        dsn=lambda: billing_db,
        lake=lambda: exports_lake,
        registry=lambda: redistributable("awards"),
        api=lambda: api,
    )
    command = export_worker_command(stores, lambda: from_url(redis_url))
    result = CliRunner().invoke(command, ["--once"])
    assert result.exit_code == 0, result.output
    record = json.loads(result.output.splitlines()[-1])
    assert record["export"] == export_id
    assert record["status"] == "complete"


async def _queued(url: str, redis_url: str, prefix: str, lake: LakeClient) -> str:
    pool = await asyncpg.create_pool(url, min_size=1, max_size=2)
    redis: Redis = from_url(redis_url)
    try:
        await pool.execute(
            "UPDATE billing.exports SET status = 'failed' WHERE status = 'queued'"
        )
        await _awards(pool)
        account = await pool.fetchval(
            "INSERT INTO billing.accounts (name, plan_id) "
            "VALUES ('worker-' || gen_random_uuid(), 'scale') RETURNING id"
        )
        exports = Exports(pool, ExportQueue(redis, prefix), lake)
        export_id = "exp_" + prefix.rstrip(":").rsplit("_", 1)[-1]
        await pool.execute(
            "INSERT INTO billing.exports (id, account_id, dataset, format) "
            "VALUES ($1, $2, 'awards', 'parquet')",
            export_id,
            account,
        )
        await exports.queue.push(export_id)
        return export_id
    finally:
        await redis.aclose()
        await pool.close()


async def _awards(pool: asyncpg.Pool) -> None:
    spec = load_registry().get("awards")
    columns = ", ".join(f'"{name}" text' for name in spec.fields)
    await pool.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await pool.execute("DROP TABLE IF EXISTS gold.awards")
    await pool.execute(
        f"CREATE TABLE gold.awards ({columns}, row_id bigint, "
        "updated_at timestamptz, deleted_at timestamptz)"
    )
    await pool.execute(
        "INSERT INTO gold.awards (procurement_id, row_id, updated_at) "
        "VALUES ('a', 1, now() - interval '1 hour')"
    )
