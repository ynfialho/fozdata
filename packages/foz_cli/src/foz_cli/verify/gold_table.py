"""The ``gold_table`` executor: run commands, then audit a gold table.

The table is the registry's ``gold.<dataset>``. ``min_records`` counts its
live rows (``deleted_at`` null); ``unique`` and ``not_null`` name columns and
hold over every row. ``row_id`` unique and not null and ``updated_at`` not
null are always checked, so a publish that broke the sync contract fails.
Column names are checked against the table before any is quoted into SQL.
"""

from collections.abc import Callable, Sequence
from typing import Any

from foz_datasets.registry import DatasetRegistry, load_registry
from psycopg import Connection, OperationalError, sql

from foz_cli.verify.audit import key_label, record_count_reasons
from foz_cli.verify.context import PASSED, Context, Outcome, failed
from foz_cli.verify.schema import GoldTableItem, unique_fields

SYNC_UNIQUE = ("row_id",)
SYNC_NOT_NULL = ("row_id", "updated_at")


def _columns(connection: Connection[Any], schema: str, table: str) -> list[str]:
    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s",
        (schema, table),
    ).fetchall()
    return [str(row[0]) for row in rows]


def _count(connection: Connection[Any], query: sql.Composed) -> int:
    row = connection.execute(query).fetchone()
    return 0 if row is None else int(row[0])


def _unique_specs(item: GoldTableItem) -> list[tuple[str, ...]]:
    specs = [SYNC_UNIQUE, *(unique_fields(spec) for spec in item.expect.unique)]
    return list(dict.fromkeys(specs))


def _not_null(item: GoldTableItem) -> list[str]:
    return list(dict.fromkeys([*SYNC_NOT_NULL, *item.expect.not_null]))


def audit_table(
    connection: Connection[Any], item: GoldTableItem, schema: str, name: str
) -> list[str]:
    """Return why a gold table misses the item's expectation, if it does."""
    label = f"{schema}.{name}"
    columns = _columns(connection, schema, name)
    if not columns:
        return [f"table {label} does not exist"]
    named: Sequence[str] = [
        *(field for spec in _unique_specs(item) for field in spec),
        *_not_null(item),
        "deleted_at",
    ]
    unknown = sorted({field for field in named if field not in columns})
    if unknown:
        return [f"table {label} has no columns {unknown}"]
    table = sql.Identifier(schema, name)
    live = _count(
        connection,
        sql.SQL("SELECT count(*) FROM {} WHERE deleted_at IS NULL").format(table),
    )
    reasons = record_count_reasons(item.expect, live, f"{label}, live rows")
    for fields in _unique_specs(item):
        keys = sql.SQL(", ").join(sql.Identifier(field) for field in fields)
        repeated = _count(
            connection,
            sql.SQL(
                "SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) AS n "
                "FROM {table} GROUP BY {keys} HAVING count(*) > 1) AS repeated"
            ).format(table=table, keys=keys),
        )
        if repeated:
            reasons.append(
                f"unique {key_label(fields)}: {repeated} repeated row(s) ({label})"
            )
    for field in _not_null(item):
        nulls = _count(
            connection,
            sql.SQL("SELECT count(*) FROM {} WHERE {} IS NULL").format(
                table, sql.Identifier(field)
            ),
        )
        if nulls:
            reasons.append(f"not_null {field}: {nulls} row(s) null ({label})")
    return reasons


def check(
    item: GoldTableItem,
    context: Context,
    registry: Callable[[], DatasetRegistry] = load_registry,
) -> Outcome:
    """Run the item's commands and audit its gold table."""
    try:
        spec = registry().get(item.dataset)
    except KeyError:
        return failed(f"dataset {item.dataset!r} is not in the gold registry")
    failure = context.run_all(item.commands)
    if failure is not None:
        return failure
    try:
        connection = context.connection_factory()
    except OperationalError as error:
        reason = str(error).strip().splitlines()[0] if str(error).strip() else ""
        return failed(f"cannot connect to Postgres: {reason}")
    with connection:
        reasons = audit_table(connection, item, spec.schema_name, spec.table_name)
    if reasons:
        return failed(*reasons)
    return Outcome(PASSED)
