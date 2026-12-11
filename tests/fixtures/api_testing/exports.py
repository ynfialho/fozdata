"""Snapshot and export helpers for tests: plans, a lake root, the routes.

The registry marks no dataset redistributable yet, so tests that need files
build a registry where chosen datasets are. Files go to the local MinIO under
a root no other test uses.
"""

import uuid
from collections.abc import Iterator
from dataclasses import dataclass

import pytest
from fake_source.lake import connect_minio, minio_settings
from lume_api.core.exports import ExportQueue, Exports, SnapshotStore
from lume_api.http.routes.exports import install_export_routes
from lume_datasets.registry import DatasetRegistry, load_registry
from lume_lake import LakeClient

from api_testing.gold import Gold, make_gold
from api_testing.stack import TIMEZONE, UPGRADE_URL, Stack


def redistributable(*names: str) -> DatasetRegistry:
    """Return the registry with ``names`` marked redistributable."""
    return DatasetRegistry(
        [
            spec.model_copy(update={"redistributable": True})
            if spec.name in names
            else spec
            for spec in load_registry()
        ]
    )


def lake_root() -> str:
    """Return an exports root no other test uses."""
    return f"tests/exports/{uuid.uuid4().hex}/"


def minio_lake() -> Iterator[LakeClient]:
    """Yield a client of the local MinIO; skip, or fail in CI, when it is down."""
    with pytest.MonkeyPatch.context() as patch:
        yield connect_minio(minio_settings(patch))


async def file_plan(
    stack: Stack,
    *,
    exports: int | None,
    snapshots: bool,
    tier: str = "scale",
) -> str:
    """Create a plan with the given exports allowance and snapshots flag."""
    plan_id = f"p{uuid.uuid4().hex[:10]}"
    await stack.pool.execute(
        "INSERT INTO billing.plans (id, name, requests_per_second, burst, "
        "records_per_month, exports_per_month, snapshots, tier) "
        "VALUES ($1, $1, 1000, 1000, NULL, $2, $3, $4)",
        plan_id,
        exports,
        snapshots,
        tier,
    )
    return plan_id


@dataclass
class FileApi:
    """The app under test with dataset and export routes over a registry."""

    gold: Gold
    exports: Exports


async def file_api(
    stack: Stack,
    registry: DatasetRegistry,
    lake: SnapshotStore | None,
    root: str,
    lag: float = 0.0,
) -> FileApi:
    """Mount dataset and export routes on the stack's app."""
    gold = await make_gold(stack, lag=lag, registry=registry)
    install_export_routes(stack.app, registry)
    exports = Exports(
        stack.pool,
        ExportQueue(stack.redis, stack.prefix),
        lake,
        root,
        TIMEZONE.key,
        UPGRADE_URL,
    )
    stack.app.state.exports = exports
    return FileApi(gold, exports)
