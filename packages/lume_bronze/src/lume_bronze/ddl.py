"""Names and DDL of the generic bronze tables.

Every identifier is built with ``psycopg.sql.Identifier``; source and dataset
names are validated first, so nothing user-controlled is ever formatted into
SQL text.
"""

import re
from typing import Any

from psycopg import Connection, sql

SCHEMA = "bronze"
COLUMNS = (
    "partition_key",
    "run_id",
    "schema_version",
    "record_no",
    "payload",
    "payload_hash",
)
MAX_TABLE_LENGTH = 54
_NAME = re.compile(r"[a-z][a-z0-9_]*")
_LOCK_NAMESPACE = "lume_bronze_ddl"


def table_name(source: str, dataset: str) -> str:
    """Return ``<source>__<dataset>`` after validating both names.

    Raises ValueError for names that are not snake_case or that make the
    table name too long for Postgres once its index name is added.
    """
    for label, value in (("source", source), ("dataset", dataset)):
        if not _NAME.fullmatch(value):
            msg = f"{label} must be snake_case, got {value!r}"
            raise ValueError(msg)
    name = f"{source}__{dataset}"
    if len(name) > MAX_TABLE_LENGTH:
        msg = f"table name {name!r} is longer than {MAX_TABLE_LENGTH} characters"
        raise ValueError(msg)
    return name


def table_identifier(source: str, dataset: str) -> sql.Identifier:
    """Return the schema-qualified identifier of a bronze table."""
    return sql.Identifier(SCHEMA, table_name(source, dataset))


def ensure_table(connection: Connection[Any], source: str, dataset: str) -> None:
    """Create the bronze schema, table and partition index when missing."""
    name = table_name(source, dataset)
    table = sql.Identifier(SCHEMA, name)
    index = sql.Identifier(f"{name}_part_idx")
    with connection.transaction(), connection.cursor() as cursor:
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (_LOCK_NAMESPACE,))
        cursor.execute(
            sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(SCHEMA))
        )
        cursor.execute(
            sql.SQL(
                "CREATE TABLE IF NOT EXISTS {} ("
                "partition_key text NOT NULL, "
                "run_id text NOT NULL, "
                "schema_version integer NOT NULL, "
                "loaded_at timestamptz NOT NULL DEFAULT now(), "
                "record_no integer NOT NULL, "
                "payload jsonb NOT NULL, "
                "payload_hash text NOT NULL)"
            ).format(table)
        )
        cursor.execute(
            sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} (partition_key)").format(
                index, table
            )
        )
