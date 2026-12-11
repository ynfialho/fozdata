"""Gold tables for API tests, created from the registry.

``make_gold`` creates every registry table in the scratch database with the
sync columns gold always has, plus ``internal_note``: a column that is not in
any registry ``fields``, to prove it never leaves the API.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
from lume_api.core.query import DatasetAccess
from lume_api.http.routes.companies import install_company_routes
from lume_api.http.routes.datasets import install_dataset_routes
from lume_datasets.registry import DatasetRegistry, DatasetSpec, load_registry

from api_testing.stack import Stack

SUPPLIER = "11222333000181"
BUYER = "11444777000161"
OTHER = "45997418000153"
NUMERIC = frozenset({"quantity", "unit_price", "total_value", "discount_percent"})
INTEGER = frozenset({"item_no", "result_no"})
DAY = timedelta(days=1)


def column_type(name: str) -> str:
    if name.endswith("_at"):
        return "timestamptz"
    if name in NUMERIC:
        return "numeric"
    if name in INTEGER:
        return "integer"
    return "text"


async def create_table(pool: asyncpg.Pool, spec: DatasetSpec) -> None:
    columns = ", ".join(f'"{name}" {column_type(name)}' for name in spec.fields)
    await pool.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await pool.execute(f"DROP TABLE IF EXISTS {spec.table}")
    await pool.execute(
        f"CREATE TABLE {spec.table} ({columns}, internal_note text DEFAULT 'secret', "
        "row_id bigint GENERATED ALWAYS AS IDENTITY, "
        "updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz)"
    )
    await pool.execute(f"CREATE INDEX ON {spec.table} (updated_at, row_id)")


@dataclass(frozen=True)
class Batch:
    start: int = 0
    supplier: str = SUPPLIER
    buyer: str = BUYER
    group: int = 1


@dataclass
class Gold:
    stack: Stack
    registry: DatasetRegistry
    access: DatasetAccess

    async def insert_awards(
        self,
        count: int,
        updated_at: datetime | None = None,
        batch: Batch | None = None,
    ) -> list[str]:
        who = batch or Batch()
        supplier, buyer, group, start = who.supplier, who.buyer, who.group, who.start
        moment = updated_at or datetime.now(UTC)
        keys: list[str] = []
        rows: list[tuple[Any, ...]] = []
        for i in range(start, start + count):
            key = f"p{i:06d}"
            keys.append(key)
            stamp = moment + timedelta(microseconds=i // group)
            rows.append((key, 1, supplier, buyer, "SP", f"item {i}", stamp))
        await self.stack.pool.executemany(
            "INSERT INTO gold.awards (procurement_id, item_no, supplier_cnpj, "
            "buyer_cnpj, uf, description, source_name, source_record_id, run_id, "
            "awarded_at, total_value, updated_at) SELECT $1, $2, $3, $4, $5, $6, "
            "'pncp', $1, 'run', $7, 10.5, $7",
            rows,
        )
        return keys


async def make_gold(
    stack: Stack,
    lag: float = 0.0,
    registry: DatasetRegistry | None = None,
    streams: int = 4,
) -> Gold:
    registry = registry or load_registry()
    for spec in registry:
        await create_table(stack.pool, spec)
    access = DatasetAccess(stack.pool, registry, lag, max_streams=streams)
    install_dataset_routes(stack.app, registry)
    install_company_routes(stack.app, registry)
    stack.app.state.datasets = access
    return Gold(stack, registry, access)
