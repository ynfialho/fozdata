"""CNPJ range bounds through the route, under the collation of each store.

The hot path compares in Postgres with the collation of the database, the cold
reader in DuckDB with its ``en_US`` one.
"""

import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime
from http import HTTPStatus
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import duckdb
import pytest
from api_testing import call
from api_testing.gold import Batch, Gold, column_type, make_gold
from api_testing.stack import Stack
from fake_source.lake import connect_minio, minio_settings
from foz_api.core.cold import ColdReader
from foz_common.settings import Settings

pytestmark = pytest.mark.anyio

ROOT = [
    "11222333000181",
    "11222333000262",
    "11222333A1B212",
    "11222333ZZZZ99",
]
LETTERS = [
    "12ABC345000000",
    "12ABC34501DE35",
    "12ABC345ZZZZ99",
]
NEIGHBOURS = [
    "11222332ZZZZ99",
    "11222334000000",
    "1122233A000100",
    "12ABC344ZZZZ99",
    "12ABC346000000",
    "12ABC34A000100",
]
STORED = [*ROOT, *LETTERS, *NEIGHBOURS]
MOMENT = datetime(2026, 11, 1, tzinfo=UTC)
THROUGH = datetime(2026, 11, 2, tzinfo=UTC)
KINDS = {
    "text": "VARCHAR",
    "integer": "BIGINT",
    "numeric": "DECIMAL(38, 10)",
    "timestamptz": "TIMESTAMPTZ",
}
RANGES: list[tuple[dict[str, str], list[str]]] = [
    ({"gte": "11222333", "lte": "11222333"}, ROOT),
    ({"gte": "11.222.333", "lte": "11.222.333"}, ROOT),
    ({"gte": "12ABC345", "lte": "12ABC345"}, LETTERS),
    ({"gte": "12.abc.345", "lte": "12.abc.345"}, LETTERS),
    ({"gte": "112223330001", "lte": "112223330001"}, ROOT[:1]),
    ({"gte": "12.ABC.345/01DE", "lte": "12.ABC.345/01DE"}, ["12ABC34501DE35"]),
    ({"gte": "12ABC345"}, [value for value in STORED if value >= "12ABC345"]),
    ({"lte": "11222333"}, [value for value in STORED if value <= "11222333ZZZZ99"]),
    ({"gte": "11222333000262", "lte": "11222333A1B212"}, ROOT[1:3]),
]


async def store_awards(gold: Gold) -> None:
    for number, supplier in enumerate(STORED):
        await gold.insert_awards(1, MOMENT, Batch(start=number, supplier=supplier))


async def move_to_history(gold: Gold, settings: Settings, root: str, tmp: Path) -> None:
    """Write the awards of Postgres to one history file and delete them there."""
    spec = gold.registry.get("awards")
    names = [*spec.fields, "row_id", "updated_at", "deleted_at"]
    found = await gold.stack.pool.fetch("SELECT * FROM gold.awards")
    kinds = ", ".join(
        f'"{name}" {"BIGINT" if name == "row_id" else KINDS[column_type(name)]}'
        for name in names
    )
    path = tmp / "batch.parquet"
    with duckdb.connect() as con:
        con.execute(f"CREATE TABLE batch ({kinds})")
        marks = ", ".join("?" for _ in names)
        con.executemany(
            "".join(["INSERT INTO batch VALUES (", marks, ")"]),
            [[record[name] for name in names] for record in found],
        )
        con.execute(f"COPY batch TO '{path}' (FORMAT parquet)")
    key = f"{root}history/awards/batch_month=2026-12/{1:026d}.parquet"
    connect_minio(settings).put_bytes(key, path.read_bytes())
    await gold.stack.pool.execute("DELETE FROM gold.awards")


async def drop_state(stack: Stack) -> None:
    await stack.pool.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_history_state")
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_publish_batches")


@pytest.fixture(name="stack")
async def stack_without_state(stack: Stack) -> AsyncGenerator[Stack]:
    await drop_state(stack)
    yield stack
    await drop_state(stack)


@pytest.fixture(params=["postgres", "duckdb"])
async def store(
    request: pytest.FixtureRequest,
    stack: Stack,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[tuple[Gold, dict[str, str]]]:
    if request.param == "postgres":
        gold = await make_gold(stack)
        await store_awards(gold)
        yield gold, {}
        return
    settings = minio_settings(monkeypatch)
    root = f"tests/cnpj/{uuid.uuid4().hex}/"
    reader = ColdReader(settings, root=root)
    gold = await make_gold(stack, cold=reader)
    await store_awards(gold)
    await move_to_history(gold, settings, root, tmp_path)
    await stack.pool.execute(
        "CREATE TABLE gold._foz_history_state "
        "(dataset text PRIMARY KEY, complete_through timestamptz)"
    )
    await stack.pool.execute(
        "INSERT INTO gold._foz_history_state VALUES ('awards', $1)", THROUGH
    )
    try:
        yield gold, {"history": "true"}
    finally:
        await reader.close()


@pytest.mark.parametrize(("bounds", "expected"), RANGES)
async def test_a_range_holds_every_cnpj_under_its_bounds(
    store: tuple[Gold, dict[str, str]],
    bounds: dict[str, str],
    expected: list[str],
) -> None:
    gold, extra = store
    issued = await gold.stack.key("pro")
    query: dict[str, Any] = {
        f"supplier_cnpj__{name}": value for name, value in bounds.items()
    }
    path = f"/v1/datasets/awards?{urlencode(query | extra)}"

    reply = await call(gold.stack.app, path, key=issued.key)

    assert reply.status == HTTPStatus.OK, reply.body
    body = reply.json()
    assert body["coverage"]["scope"] == ("full" if extra else "recent")
    assert sorted(row["supplier_cnpj"] for row in body["data"]) == sorted(expected)
