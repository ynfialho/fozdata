"""T15 acceptance: snapshot + deltas + sync rebuild the table, checksum equal.

Rows change between snapshots the way dbt changes them: updates, soft
deletes (tombstones), a row brought back, new rows, many rows sharing one
``updated_at``. The client side is what the API documents: load the latest
full snapshot, upsert each later delta by primary key, then sync from the
last ``snapshot_at``.
"""

import asyncio
import hashlib
import json
from datetime import UTC, datetime
from decimal import Decimal
from http import HTTPStatus
from string import Template
from typing import Any, cast
from urllib.parse import quote

import asyncpg
import pyarrow as pa
import pytest
from api_testing import call
from api_testing.exports import file_api, lake_root, redistributable
from api_testing.gold import Batch
from api_testing.parquet import parquet_types, read_parquet
from api_testing.stack import Stack
from click.testing import CliRunner
from foz_api.core.exports import (
    SnapshotManifest,
    latest_manifest,
    rebuild_chain,
    snapshot_folder,
)
from foz_api.settings import ApiSettings
from foz_cli.main import FozGroup
from foz_cli.snapshot import (
    Read,
    SnapshotError,
    SnapshotRequest,
    Stores,
    Target,
    arrow_type,
    record_batch,
    snapshot_command,
    take_snapshot,
    write_range,
)
from foz_datasets.registry import SYNC_COLUMNS, DatasetSpec, load_registry
from foz_lake import LakeClient

pytestmark = pytest.mark.anyio

LONG_AGO = datetime(2026, 1, 1, tzinfo=UTC)
PAGE = 7
ROWS = 60
SMALL_BATCH = 10
FIRST_DELTA_ROWS = 8
SELECT_ALL = Template("SELECT ${columns} FROM ${table}")
LAST_DELTA_ROWS = 2


def normal(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


def key_of(spec: DatasetSpec, row: dict[str, Any]) -> tuple[Any, ...]:
    return tuple(row[column] for column in spec.primary_key)


def checksum(rows: list[dict[str, Any]]) -> str:
    ordered = sorted(rows, key=lambda row: row["row_id"])
    text = json.dumps(ordered, sort_keys=True, default=str)
    return hashlib.md5(text.encode(), usedforsecurity=False).hexdigest()


async def table_rows(stack: Stack, spec: DatasetSpec) -> list[dict[str, Any]]:
    columns = ", ".join(f'"{name}"' for name in (*spec.fields, *SYNC_COLUMNS))
    records = await stack.pool.fetch(
        SELECT_ALL.substitute(columns=columns, table=spec.table)
    )
    return [{k: normal(v) for k, v in record.items()} for record in records]


def file_rows(lake: LakeClient, key: str) -> list[dict[str, Any]]:
    table = read_parquet(lake.get_bytes(key))
    assert "internal_note" not in table.column_names
    return [{k: normal(v) for k, v in row.items()} for row in table.to_pylist()]


async def sync_rows(stack: Stack, key: str, since: datetime) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    query = f"updated_since={quote(since.isoformat())}"
    while True:
        reply = await call(
            stack.app, f"/v1/datasets/awards?limit={PAGE}&{query}", key=key
        )
        assert reply.status == HTTPStatus.OK, reply.body
        body = reply.json()
        rows += body["data"]
        if not body["has_more"]:
            return rows
        query = f"cursor={body['next_cursor']}"


async def snapshot(
    stack: Stack, lake: LakeClient, root: str, kind: str
) -> SnapshotManifest:
    spec = redistributable("awards").get("awards")
    request = SnapshotRequest(spec, "full" if kind == "full" else "delta", 0, root)
    async with stack.pool.acquire() as connection:
        return await take_snapshot(connection, lake, request)


async def test_snapshot_deltas_and_sync_rebuild_the_table(
    stack: Stack, exports_lake: LakeClient
) -> None:
    lake, root = exports_lake, lake_root()
    api = await file_api(stack, redistributable("awards"), lake, root)
    spec = api.gold.registry.get("awards")
    issued = await stack.key("scale")
    execute = stack.pool.execute
    await api.gold.insert_awards(ROWS, LONG_AGO, Batch(group=SMALL_BATCH))
    await execute(
        "UPDATE gold.awards SET deleted_at = now() - interval '1 day', "
        "updated_at = now() - interval '1 day' WHERE procurement_id = 'p000059'"
    )
    full = await snapshot(stack, lake, root, "full")
    assert (full.row_count, full.tombstone_count) == (ROWS, 1)

    await execute(
        "UPDATE gold.awards SET total_value = 99.125, updated_at = now() "
        "WHERE procurement_id IN ('p000001', 'p000002')"
    )
    await execute(
        "UPDATE gold.awards SET deleted_at = now(), updated_at = now() "
        "WHERE procurement_id = 'p000003'"
    )
    await api.gold.insert_awards(5, LONG_AGO, Batch(start=100))
    await execute(
        "UPDATE gold.awards SET updated_at = now() WHERE procurement_id >= 'p000100'"
    )
    first = await snapshot(stack, lake, root, "delta")
    assert first.since == full.snapshot_at
    assert first.row_count == FIRST_DELTA_ROWS
    empty = await snapshot(stack, lake, root, "delta")
    assert (empty.row_count, empty.files) == (0, ())

    await execute(
        "UPDATE gold.awards SET deleted_at = NULL, updated_at = now() "
        "WHERE procurement_id = 'p000003'"
    )
    await execute(
        "UPDATE gold.awards SET description = 'changed', updated_at = now() "
        "WHERE procurement_id = 'p000010'"
    )
    last = await snapshot(stack, lake, root, "delta")
    assert last.row_count == LAST_DELTA_ROWS

    await execute(
        "UPDATE gold.awards SET deleted_at = now(), updated_at = now() "
        "WHERE procurement_id = 'p000020'"
    )
    await api.gold.insert_awards(3, datetime.now(UTC), Batch(start=200))

    chain = rebuild_chain(lake, root, "awards")
    assert [m.snapshot_at for m in chain] == [
        m.snapshot_at for m in (full, first, empty, last)
    ]
    rebuilt: dict[tuple[Any, ...], dict[str, Any]] = {}
    for item in chain:
        folder = snapshot_folder(root, "awards", item.snapshot_at)
        for entry in item.files:
            for row in file_rows(lake, folder + entry.name):
                rebuilt[key_of(spec, row)] = row
    for row in await sync_rows(stack, issued.key, last.snapshot_at):
        rebuilt[key_of(spec, row)] = row

    expected = await table_rows(stack, spec)
    assert len(rebuilt) == len(expected) == ROWS + 5 + 3
    assert checksum(list(rebuilt.values())) == checksum(expected)


async def test_files_are_split_by_size_and_hold_the_sync_columns(
    stack: Stack, exports_lake: LakeClient
) -> None:
    api = await file_api(stack, redistributable("awards"), exports_lake, lake_root())
    await api.gold.insert_awards(25, LONG_AGO)
    spec = api.gold.registry.get("awards")
    folder = f"{lake_root()}split/"
    target = Target(exports_lake, lambda _until: folder, "parquet", 1)
    async with stack.pool.acquire() as connection:
        written = await write_range(
            connection, Read(spec, 0, batch_rows=SMALL_BATCH), target
        )
    assert [entry.rows for entry in written.files] == [10, 10, 5]
    rows = [
        row for e in written.files for row in file_rows(exports_lake, folder + e.name)
    ]
    assert [row["procurement_id"] for row in rows] == [f"p{i:06d}" for i in range(25)]
    assert set(rows[0]) == {*spec.fields, *SYNC_COLUMNS}
    types = parquet_types(exports_lake.get_bytes(folder + written.files[0].name))
    assert types["updated_at"] == "timestamp[us, tz=UTC]"
    assert types["total_value"] == "string"


def test_arrays_and_bytes_keep_their_shape() -> None:
    assert str(arrow_type("ARRAY", None, None, "_int4")) == "list<item: int32>"
    assert str(arrow_type("ARRAY", None, None, "_text")) == "list<item: string>"
    assert str(arrow_type("ARRAY", None, None, "_uuid")) == "list<item: string>"
    assert str(arrow_type("bytea", None, None)) == "binary"


def test_values_a_column_type_cannot_hold_are_made_to_fit() -> None:
    schema = pa.schema(
        [
            pa.field("price", arrow_type("numeric", 12, 4)),
            pa.field("tags", arrow_type("ARRAY", None, None, "_varchar")),
            pa.field("note", pa.string()),
        ]
    )
    rows: list[tuple[object, ...]] = [
        (Decimal("NaN"), ["a", 1], 5),
        (Decimal("1.5"), None, None),
        (Decimal("Infinity"), [], "x"),
    ]
    table = record_batch(schema, cast("list[asyncpg.Record]", rows))
    assert table.to_pylist() == [
        {"price": None, "tags": ["a", "1"], "note": "5"},
        {"price": Decimal("1.5000"), "tags": None, "note": None},
        {"price": None, "tags": [], "note": "x"},
    ]


def test_numeric_with_a_declared_precision_is_a_decimal() -> None:
    assert str(arrow_type("numeric", 12, 4)) == "decimal128(12, 4)"
    assert str(arrow_type("numeric", None, None)) == "string"
    assert str(arrow_type("bigint", None, None)) == "int64"
    assert str(arrow_type("jsonb", None, None)) == "string"


async def test_snapshots_are_refused_for_datasets_that_are_not_redistributable(
    stack: Stack, exports_lake: LakeClient
) -> None:
    await file_api(stack, load_registry(), exports_lake, lake_root())
    spec = load_registry().get("awards")
    async with stack.pool.acquire() as connection:
        with pytest.raises(SnapshotError, match="not redistributable"):
            await take_snapshot(
                connection, exports_lake, SnapshotRequest(spec, "full", 0, lake_root())
            )


async def test_a_delta_needs_a_snapshot_before_it(
    stack: Stack, exports_lake: LakeClient
) -> None:
    root = lake_root()
    await file_api(stack, redistributable("awards"), exports_lake, root)
    with pytest.raises(SnapshotError, match="--full"):
        await snapshot(stack, exports_lake, root, "delta")
    await snapshot(stack, exports_lake, root, "full")
    async with stack.pool.acquire() as connection:
        spec = redistributable("awards").get("awards")
        request = SnapshotRequest(spec, "delta", 3600, root)
        with pytest.raises(SnapshotError, match="sync lag"):
            await take_snapshot(connection, exports_lake, request)


def test_the_command_writes_a_snapshot_and_prints_a_summary(
    billing_db: str, exports_lake: LakeClient
) -> None:
    root = lake_root()
    asyncio.run(_awards_table(billing_db))
    api = ApiSettings.load(env_file=None).model_copy(
        update={"exports_root": root, "sync_lag_seconds": 0}
    )
    stores = Stores(
        dsn=lambda: billing_db,
        lake=lambda: exports_lake,
        registry=lambda: redistributable("awards"),
        api=lambda: api,
    )
    runner = CliRunner()
    command = snapshot_command(stores)
    full = runner.invoke(command, ["awards", "--full"])
    assert full.exit_code == 0, full.output
    summary = json.loads(full.output)
    assert (summary["kind"], summary["row_count"]) == ("full", 2)
    delta = runner.invoke(command, ["awards", "--delta"])
    assert delta.exit_code == 0, delta.output
    assert json.loads(delta.output)["since"] == summary["snapshot_at"]
    newest = latest_manifest(exports_lake, root, "awards")
    assert newest is not None
    assert newest.kind == "delta"
    for arguments, message in [
        (["awards"], "--full or --delta"),
        (["nope", "--full"], "unknown dataset"),
    ]:
        refused = runner.invoke(command, arguments)
        assert refused.exit_code != 0
        assert message in refused.output
    strict = Stores(
        dsn=lambda: billing_db,
        lake=lambda: exports_lake,
        registry=load_registry,
        api=lambda: api,
    )
    refused = runner.invoke(
        FozGroup(commands={"snapshot": snapshot_command(strict)}),
        ["snapshot", "awards", "--full"],
    )
    assert refused.exit_code == 1
    assert "not redistributable" in refused.output


async def _awards_table(url: str) -> None:
    connection = await asyncpg.connect(url)
    try:
        spec = load_registry().get("awards")
        columns = ", ".join(f'"{name}" text' for name in spec.fields)
        await connection.execute("CREATE SCHEMA IF NOT EXISTS gold")
        await connection.execute("DROP TABLE IF EXISTS gold.awards")
        await connection.execute(
            f"CREATE TABLE gold.awards ({columns}, row_id bigint, "
            "updated_at timestamptz, deleted_at timestamptz)"
        )
        await connection.execute(
            "INSERT INTO gold.awards (procurement_id, row_id, updated_at) "
            "VALUES ('a', 1, now() - interval '1 hour'), "
            "('b', 2, now() - interval '1 hour')"
        )
    finally:
        await connection.close()
