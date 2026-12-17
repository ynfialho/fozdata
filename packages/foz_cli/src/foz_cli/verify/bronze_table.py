"""The ``bronze_table`` executor: run commands, then audit a bronze table.

The whole table ``bronze.<source>__<dataset>`` is audited: its row count,
unique keys and not-null fields, read from the ``payload`` column. A key
missing from a payload counts as null. Field names are bound as query
parameters, never formatted into SQL.

The table's Parquet copy on the lake is checked too, for the partitions the
item's own ``foz load`` commands loaded with Parquet on (partitions loaded
earlier, or with ``--no-parquet``, are not audited). For each of them, the
latest file of its folder
``bronze/<source>/<dataset>/<partition_key>/`` (the highest run_id) must be
the table's run, ``<run_id>.parquet``, holding that partition and run only,
with the same row count and the same payload hashes (compared by an md5 over
the sorted hashes). Older run files are expected and ignored.
"""

from datetime import date
from typing import Any

from foz_bronze.ddl import SCHEMA, table_identifier, table_name
from foz_bronze.parquet import BRONZE_PREFIX, PARQUET_SUFFIX, BronzeParquet
from foz_ingest.contract import Dataset
from foz_ingest.registry import Registry
from psycopg import Connection, OperationalError, sql

from foz_cli.verify.audit import key_label, record_count_reasons
from foz_cli.verify.context import PASSED, Context, Outcome, failed
from foz_cli.verify.schema import LOAD, BronzeTableItem, unique_fields

NO_PARQUET = "--no-parquet"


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


def _exists(connection: Connection[Any], name: str) -> bool:
    query = sql.SQL("SELECT to_regclass(%s::text)")
    return _scalar(connection, query, [name]) is not None


def audit_table(connection: Connection[Any], item: BronzeTableItem) -> list[str]:
    """Return why a bronze table misses the item's expectation, if it does."""
    name = f"{SCHEMA}.{table_name(item.source, item.dataset)}"
    if not _exists(connection, name):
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


Content = tuple[str, str, int, str]


def _table_contents(
    connection: Connection[Any], table: sql.Identifier
) -> dict[str, Content]:
    rows = connection.execute(
        sql.SQL(
            "SELECT partition_key, run_id, count(*), "
            "md5(string_agg(payload_hash, ',' ORDER BY payload_hash)) "
            "FROM {} GROUP BY partition_key, run_id ORDER BY partition_key, run_id"
        ).format(table)
    ).fetchall()
    return {
        str(key): (key, run, int(count), digest) for key, run, count, digest in rows
    }


def _latest_files(
    parquet: BronzeParquet, item: BronzeTableItem
) -> dict[str, tuple[str, list[Content]]]:
    found: dict[str, dict[str, list[Content]]] = {}
    for summary in parquet.summaries(item.source, item.dataset):
        key, _, name = summary.path.rpartition("/")
        found.setdefault(key, {}).setdefault(name, []).append(
            (summary.partition_key, summary.run_id, summary.rows, summary.digest)
        )
    latest: dict[str, tuple[str, list[Content]]] = {}
    for key, files in found.items():
        name = max(files)
        latest[key] = (name, files[name])
    return latest


def _options(argv: tuple[str, ...]) -> dict[str, str]:
    options: dict[str, str] = {}
    pending: str | None = None
    for token in argv:
        if pending is not None:
            options[pending] = token
            pending = None
        elif token.startswith("--") and "=" in token:
            name, _, value = token.partition("=")
            options[name] = value
        elif token.startswith("--"):
            pending = token
    return options


def loaded_keys(item: BronzeTableItem, registry: Registry) -> set[str]:
    """Return the partition keys the item's ``foz load`` commands wrote Parquet for."""
    source = registry.sources.get(item.source)
    datasets: tuple[Dataset, ...] = () if source is None else tuple(source.datasets)
    dataset = next((each for each in datasets if each.name == item.dataset), None)
    keys: set[str] = set()
    for argv in item.commands:
        if dataset is None or argv[:3] != (LOAD, item.source, item.dataset):
            continue
        if NO_PARQUET in argv:
            continue
        options = _options(argv[3:])
        since = options.get("--since")
        if since is None:
            continue
        first = date.fromisoformat(since)
        last = date.fromisoformat(options.get("--until", since))
        keys |= {partition.key for partition in dataset.partitions(first, last)}
    return keys


def audit_parquet(
    connection: Connection[Any],
    parquet: BronzeParquet,
    item: BronzeTableItem,
    keys: set[str],
) -> list[str]:
    """Return why the latest Parquet file of the ``keys`` partitions differs."""
    folder = f"{BRONZE_PREFIX}/{item.source}/{item.dataset}"
    table = table_identifier(item.source, item.dataset)
    latest = _latest_files(parquet, item)
    reasons: list[str] = []
    for key, want in _table_contents(connection, table).items():
        if key not in keys:
            continue
        run = want[1]
        if key not in latest:
            reasons.append(
                f"parquet {folder}/{key}/ has no file; the table holds run {run}"
            )
            continue
        name, got = latest[key]
        path = f"{folder}/{key}/{name}"
        if name != f"{run}{PARQUET_SUFFIX}":
            reasons.append(
                f"latest parquet {path} is run {name.removesuffix(PARQUET_SUFFIX)}, "
                f"the table holds run {run}"
            )
        elif got != [want]:
            reasons.append(
                f"latest parquet {path} holds {_describe(got)}, "
                f"the table holds {_describe([want])}"
            )
    return reasons


def _describe(contents: list[Content]) -> str:
    return "; ".join(
        f"{key} run {run}: {rows} row(s), hashes md5 {digest}"
        for key, run, rows, digest in contents
    )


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
        keys = loaded_keys(item, context.registry)
        name = f"{SCHEMA}.{table_name(item.source, item.dataset)}"
        if keys and _exists(connection, name):
            with context.parquet() as parquet:
                reasons += audit_parquet(connection, parquet, item, keys)
    if reasons:
        return failed(*reasons)
    return Outcome(PASSED)
