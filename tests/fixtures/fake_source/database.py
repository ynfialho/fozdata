"""Test database helpers: the compose Postgres, with skip-locally/fail-in-CI."""

import os
import uuid
from typing import Any
from urllib.parse import urlparse

import psycopg
import pytest
from lume_common.settings import Settings
from psycopg import Connection, OperationalError, sql

LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
BRONZE = "bronze"


def database_url() -> str:
    url = Settings.load(env_file=None).database_url
    if urlparse(url).hostname not in LOCAL_HOSTS:
        pytest.fail(f"bronze tests only run against a local Postgres, not {url}")
    return url


def connect_postgres() -> Connection[Any]:
    """Return an autocommit connection; skip, or fail in CI, if Postgres is down."""
    try:
        return psycopg.connect(database_url(), autocommit=True, connect_timeout=5)
    except OperationalError as error:
        message = f"Postgres is unreachable (run docker compose up -d): {error}"
        if os.environ.get("CI") == "true":
            pytest.fail(message)
        pytest.skip(message)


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
