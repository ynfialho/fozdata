"""Plain-SQL migrations of the ``billing`` schema, applied in file-name order.

Each ``NNNN_<name>.sql`` file in this package runs once, in its own
transaction, and is recorded in ``billing.schema_migrations``. An advisory
lock serialises concurrent appliers, such as several API workers starting at
once.
"""

from dataclasses import dataclass
from importlib import resources

import asyncpg
from asyncpg.pool import PoolConnectionProxy

SCHEMA = "billing"
LOCK_ID = 7_013_013
_BOOTSTRAP = """
CREATE SCHEMA IF NOT EXISTS billing;
CREATE TABLE IF NOT EXISTS billing.schema_migrations (
    version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);
"""


@dataclass(frozen=True)
class Migration:
    """One SQL file of this package."""

    version: str
    sql: str


def migrations() -> list[Migration]:
    """Return every migration of this package, oldest first."""
    folder = resources.files(__package__)
    files = sorted(
        (item for item in folder.iterdir() if item.name.endswith(".sql")),
        key=lambda item: item.name,
    )
    return [
        Migration(item.name.removesuffix(".sql"), item.read_text("utf-8"))
        for item in files
    ]


async def migrate(connection: asyncpg.Connection | PoolConnectionProxy) -> list[str]:
    """Apply pending migrations and return the versions applied now."""
    applied: list[str] = []
    async with connection.transaction():
        await connection.execute("SELECT pg_advisory_xact_lock($1)", LOCK_ID)
        await connection.execute(_BOOTSTRAP)
        rows = await connection.fetch("SELECT version FROM billing.schema_migrations")
        done = {str(row["version"]) for row in rows}
        for migration in migrations():
            if migration.version in done:
                continue
            await connection.execute(migration.sql)
            await connection.execute(
                "INSERT INTO billing.schema_migrations (version) VALUES ($1)",
                migration.version,
            )
            applied.append(migration.version)
    return applied
