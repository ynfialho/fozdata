"""T15 over HTTP: snapshot listings and export jobs, with their refusals."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from http import HTTPStatus
from typing import Any, cast

import pytest
from api_testing import call, post_json
from api_testing.exports import (
    file_api,
    file_plan,
    lake_root,
    minio_lake,
    redistributable,
)
from api_testing.stack import Stack
from lume_api.core.exports import (
    MANIFEST,
    FileEntry,
    SnapshotManifest,
    snapshot_folder,
)
from lume_datasets.registry import DatasetRegistry, load_registry
from lume_lake import LakeClient

pytestmark = pytest.mark.anyio

SNAPSHOTS = "/v1/datasets/awards/snapshots"
EXPORTS = "/v1/exports"
HOUR_SECONDS = 3600
BASE = datetime(2026, 11, 1, tzinfo=UTC)
TWO = 2


@pytest.fixture(scope="session")
def lake() -> Iterator[LakeClient]:
    yield from minio_lake()


def manifest(
    kind: str, at: datetime, since: datetime | None, files: int = 1
) -> SnapshotManifest:
    return SnapshotManifest(
        dataset="awards",
        kind="full" if kind == "full" else "delta",
        snapshot_at=at,
        since=since,
        row_count=files * 10,
        tombstone_count=1,
        columns=("procurement_id",),
        files=tuple(FileEntry(f"part-{i:05d}.parquet", 10, 100) for i in range(files)),
        created_at=at,
    )


def publish(lake: LakeClient, root: str, item: SnapshotManifest) -> None:
    folder = snapshot_folder(root, "awards", item.snapshot_at)
    for entry in item.files:
        lake.put_bytes(folder + entry.name, b"parquet")
    lake.put_bytes(folder + MANIFEST, item.to_json())


async def exports_of(stack: Stack, account_id: int) -> int:
    query = "SELECT count(*) FROM billing.exports WHERE account_id = $1"
    return int(await stack.pool.fetchval(query, account_id))


async def post_export(stack: Stack, key: str, body: dict[str, Any]) -> Any:
    return await post_json(stack.app, EXPORTS, key, body)


async def test_snapshots_of_a_dataset_that_is_not_redistributable_are_403(
    stack: Stack, lake: LakeClient
) -> None:
    await file_api(stack, load_registry(), lake, lake_root())
    plan = await file_plan(stack, exports=None, snapshots=True)
    issued = await stack.key(plan)
    reply = await call(stack.app, SNAPSHOTS, key=issued.key)
    assert reply.status == HTTPStatus.FORBIDDEN
    body = reply.json()
    assert body["type"].endswith("not-redistributable")
    assert body["license"].startswith("UNVERIFIED")


async def test_snapshots_need_a_plan_that_includes_them(
    stack: Stack, lake: LakeClient
) -> None:
    await file_api(stack, redistributable("awards"), lake, lake_root())
    for plan in ("free", "essential"):
        issued = await stack.key(plan)
        reply = await call(stack.app, SNAPSHOTS, key=issued.key)
        assert reply.status == HTTPStatus.FORBIDDEN
        assert reply.json()["type"].endswith("snapshots-not-in-plan")


async def test_snapshots_list_the_latest_full_and_later_deltas(
    stack: Stack, lake: LakeClient
) -> None:
    root = lake_root()
    await file_api(stack, redistributable("awards"), lake, root)
    hour = timedelta(hours=1)
    publish(lake, root, manifest("full", BASE, None))
    publish(lake, root, manifest("delta", BASE + hour, BASE))
    publish(lake, root, manifest("full", BASE + 2 * hour, None, files=TWO))
    publish(lake, root, manifest("delta", BASE + 3 * hour, BASE + 2 * hour))
    unfinished = snapshot_folder(root, "awards", BASE + 4 * hour)
    lake.put_bytes(unfinished + "part-00000.parquet", b"partial")
    issued = await stack.key("pro")
    reply = await call(stack.app, SNAPSHOTS, key=issued.key)
    assert reply.status == HTTPStatus.OK, reply.body
    body = reply.json()
    assert [s["kind"] for s in body["snapshots"]] == ["full", "delta"]
    assert body["snapshots"][0]["snapshot_at"] == (BASE + 2 * hour).isoformat()
    assert body["snapshots"][1]["since"] == (BASE + 2 * hour).isoformat()
    assert body["sync_updated_since"] == (BASE + 3 * hour).isoformat()
    assert body["expires_in"] == HOUR_SECONDS
    assert body["primary_key"] == ["procurement_id", "item_no", "supplier_cnpj"]
    files = body["snapshots"][0]["files"]
    assert [f["name"] for f in files] == ["part-00000.parquet", "part-00001.parquet"]
    assert "X-Amz-Signature=" in files[0]["url"]
    assert f"X-Amz-Expires={HOUR_SECONDS}" in files[0]["url"]
    assert snapshot_folder(root, "awards", BASE + 2 * hour) in files[0]["url"]


async def test_snapshots_before_the_first_full_one_are_empty(
    stack: Stack, lake: LakeClient
) -> None:
    await file_api(stack, redistributable("awards"), lake, lake_root())
    issued = await stack.key("scale")
    reply = await call(stack.app, SNAPSHOTS, key=issued.key)
    assert reply.status == HTTPStatus.OK
    assert reply.json()["snapshots"] == []
    assert reply.json()["sync_updated_since"] is None


async def test_without_a_lake_files_are_503(stack: Stack) -> None:
    await file_api(stack, redistributable("awards"), None, lake_root())
    issued = await stack.key("pro")
    reply = await call(stack.app, SNAPSHOTS, key=issued.key)
    assert reply.status == HTTPStatus.SERVICE_UNAVAILABLE
    posted = await post_export(stack, issued.key, {"dataset": "awards"})
    assert posted.status == HTTPStatus.SERVICE_UNAVAILABLE
    assert await exports_of(stack, issued.account_id) == 0


async def test_exports_of_a_dataset_that_is_not_redistributable_are_403(
    stack: Stack, lake: LakeClient
) -> None:
    await file_api(stack, load_registry(), lake, lake_root())
    issued = await stack.key("scale")
    for dataset in load_registry().names():
        reply = await post_export(stack, issued.key, {"dataset": dataset})
        assert reply.status == HTTPStatus.FORBIDDEN, dataset
        assert reply.json()["type"].endswith("not-redistributable")
    assert await exports_of(stack, issued.account_id) == 0


async def test_exports_need_a_plan_with_exports(stack: Stack, lake: LakeClient) -> None:
    await file_api(stack, redistributable("awards"), lake, lake_root())
    issued = await stack.key("free")
    reply = await post_export(stack, issued.key, {"dataset": "awards"})
    assert reply.status == HTTPStatus.FORBIDDEN
    assert reply.json()["type"].endswith("exports-not-in-plan")


async def test_exports_need_the_dataset_plan(stack: Stack, lake: LakeClient) -> None:
    pro_only = DatasetRegistry(
        [
            spec.model_copy(update={"redistributable": True, "min_plan": "pro"})
            for spec in load_registry()
        ]
    )
    await file_api(stack, pro_only, lake, lake_root())
    issued = await stack.key("essential")
    reply = await post_export(stack, issued.key, {"dataset": "awards"})
    assert reply.status == HTTPStatus.FORBIDDEN
    assert reply.json()["type"].endswith("plan-required")


async def test_exports_count_against_the_month_but_failed_ones_do_not(
    stack: Stack, lake: LakeClient
) -> None:
    await file_api(stack, redistributable("awards"), lake, lake_root())
    plan = await file_plan(stack, exports=TWO, snapshots=False)
    issued = await stack.key(plan)
    ids: list[str] = []
    for _ in range(TWO):
        reply = await post_export(stack, issued.key, {"dataset": "awards"})
        assert reply.status == HTTPStatus.ACCEPTED, reply.body
        ids.append(reply.json()["id"])
    refused = await post_export(stack, issued.key, {"dataset": "awards"})
    assert refused.status == HTTPStatus.PAYMENT_REQUIRED
    body = refused.json()
    assert body["type"].endswith("export-quota-exceeded")
    assert (body["exports_used"], body["exports_quota"]) == (TWO, TWO)
    await stack.pool.execute(
        "UPDATE billing.exports SET status = 'failed' WHERE id = $1", ids[0]
    )
    again = await post_export(stack, issued.key, {"dataset": "awards"})
    assert again.status == HTTPStatus.ACCEPTED
    await stack.pool.execute(
        "UPDATE billing.exports SET created_at = now() - interval '40 days' "
        "WHERE account_id = $1",
        issued.account_id,
    )
    next_month = await post_export(stack, issued.key, {"dataset": "awards"})
    assert next_month.status == HTTPStatus.ACCEPTED


async def test_export_requests_are_validated(stack: Stack, lake: LakeClient) -> None:
    await file_api(stack, redistributable("awards"), lake, lake_root())
    issued = await stack.key("scale")
    for body in [
        {"dataset": "nope"},
        {"dataset": "awards", "format": "csv"},
        {"dataset": "awards", "filters": {"internal_note": "x"}},
        {"dataset": "awards", "filters": {"description": "x"}},
        {"dataset": "awards", "filters": {"awarded_at__gte": "yesterday"}},
        {"dataset": "awards", "extra": 1},
    ]:
        reply = await post_export(stack, issued.key, body)
        assert reply.status == HTTPStatus.UNPROCESSABLE_ENTITY, body
        assert reply.json()["type"].endswith("invalid-request"), body
    assert await exports_of(stack, issued.account_id) == 0


async def test_an_export_is_queued_and_only_its_account_sees_it(
    stack: Stack, lake: LakeClient
) -> None:
    api = await file_api(stack, redistributable("awards"), lake, lake_root())
    owner = await stack.key("scale")
    stranger = await stack.key("scale")
    reply = await post_export(
        stack,
        owner.key,
        {
            "dataset": "awards",
            "format": "ndjson",
            "filters": {"uf": "SP", "awarded_at__gte": "2026-01-01T00:00:00Z"},
        },
    )
    assert reply.status == HTTPStatus.ACCEPTED, reply.body
    job = reply.json()
    assert reply.headers["location"] == f"{EXPORTS}/{job['id']}"
    assert job["status"] == "queued"
    assert job["filters"] == {"uf": "SP", "awarded_at__gte": "2026-01-01T00:00:00Z"}
    assert job["files"] == []
    queued = cast("list[bytes]", await stack.redis.lrange(api.exports.queue.key, 0, -1))
    assert [item.decode() for item in queued] == [job["id"]]
    shown = await call(stack.app, f"{EXPORTS}/{job['id']}", key=owner.key)
    assert shown.status == HTTPStatus.OK
    assert shown.json()["format"] == "ndjson"
    for key, path in [
        (stranger.key, f"{EXPORTS}/{job['id']}"),
        (owner.key, f"{EXPORTS}/exp_missing"),
    ]:
        hidden = await call(stack.app, path, key=key)
        assert hidden.status == HTTPStatus.NOT_FOUND
        assert hidden.json()["type"].endswith("export-not-found")
