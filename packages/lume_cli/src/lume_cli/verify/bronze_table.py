"""The ``bronze_table`` executor: run commands, then audit a bronze table.

The whole table ``bronze.<source>__<dataset>`` is audited: its row count,
unique keys and not-null fields, read from the ``payload`` column. A key
missing from a payload counts as null. Field names are bound as query
parameters, never formatted into SQL.
"""

from typing import Any

from lume_bronze.ddl import SCHEMA, table_identifier, table_name
from psycopg import Connection, OperationalError, sql

from lume_cli.verify.audit import key_label, record_count_reasons
from lume_cli.verify.context import PASSED, Context, Outcome, failed
from lume_cli.verify.schema import BronzeTableItem, unique_fields


def _scalar(
    connection: Connection[Any], query: sql.SQL | sql.Composed, params: list[str]
) -> Any:
    row = connection.execute(query, params).fetchone()
    return None if row is None else row[0]


def _repeated(
    connection: Connection[Any], table: sql.Identifier, fields: tuple[str, ...]
) -> tuple[int, str | None]:
    values = sql.SQL(", ").join(sql.SQL("payload -> %s::text") for _ in fields)
    query = sql.SQL(
        "SELECT coalesce(sum(n - 1), 0), min(k) FROM ("
        "SELECT jsonb_build_array({values})::text AS k, count(*) AS n "
        "FROM {table} GROUP BY 1 HAVING count(*) > 1) AS repeated"
    ).format(values=values, table=table)
    row = connection.execute(query, list(fields)).fetchone()
    if row is None:
        return 0, None
    return int(row[0]), row[1]


def _nulls(connection: Connection[Any], table: sql.Identifier, name: str) -> int:
    query = sql.SQL(
        "SELECT count(*) FROM {} "
        "WHERE coalesce(payload -> %s::text, 'null'::jsonb) = 'null'::jsonb"
    ).format(table)
    return int(_scalar(connection, query, [name]))


def audit_table(connection: Connection[Any], item: BronzeTableItem) -> list[str]:
    """Return why a bronze table misses the item's expectation, if it does."""
    name = f"{SCHEMA}.{table_name(item.source, item.dataset)}"
    exists = _scalar(connection, sql.SQL("SELECT to_regclass(%s::text)"), [name])
    if exists is None:
        return [f"table {name} does not exist"]
    table = table_identifier(item.source, item.dataset)
    count = int(
        _scalar(connection, sql.SQL("SELECT count(*) FROM {}").format(table), [])
    )
    reasons = record_count_reasons(item.expect, count, name)
    for spec in item.expect.unique:
        fields = unique_fields(spec)
        repeated, example = _repeated(connection, table, fields)
        if repeated:
            reasons.append(
                f"unique {key_label(fields)}: {repeated} repeated row(s), "
                f"e.g. {example} ({name})"
            )
    for field in item.expect.not_null:
        nulls = _nulls(connection, table, field)
        if nulls:
            reasons.append(f"not_null {field}: {nulls} row(s) missing or null ({name})")
    return reasons


def check(item: BronzeTableItem, context: Context) -> Outcome:
    """Run the item's commands and audit its bronze table."""
    failure = context.run_all(item.commands)
    if failure is not None:
        return failure
    try:
        connection = context.connection_factory()
    except OperationalError as error:
        reason = str(error).strip().splitlines()[0] if str(error).strip() else ""
        return failed(f"cannot connect to Postgres: {reason}")
    with connection:
        reasons = audit_table(connection, item)
    if reasons:
        return failed(*reasons)
    return Outcome(PASSED)
