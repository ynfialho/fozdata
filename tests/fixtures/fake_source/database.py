"""Test database helpers: the compose Postgres, located by ``services``."""

import uuid
from typing import Any

import psycopg
from psycopg import Connection, sql
from services import require

BRONZE = "bronze"


def database_url() -> str:
    return require("postgres")


def connect_postgres() -> Connection[Any]:
    """Return an autocommit connection to the compose Postgres."""
    return psycopg.connect(database_url(), autocommit=True, connect_timeout=5)


def unique_source() -> str:
    return f"t{uuid.uuid4().hex[:12]}"


def drop_source_tables(connection: Connection[Any], source: str) -> None:
    rows = connection.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = %s AND table_name LIKE %s",
        (BRONZE, f"{source}\\_\\_%"),
    ).fetchall()
    for (name,) in rows:
        connection.execute(
            sql.SQL("DROP TABLE {}").format(sql.Identifier(BRONZE, str(name)))
        )
