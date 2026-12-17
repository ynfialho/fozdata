"""Benchmark DuckDB reading and writing month-partitioned Parquet on the lake.

Copies a gold table from Postgres to ``scratch/duckdb-bench/`` in the lake
bucket, replicated ``--scale`` times with rows spread over 24 months, then
times the first query of a fresh connection, a full scan, a one-month read and
a primary-key lookup. Each step runs in a new process on a new connection, so
no cache is shared and the reported peak RSS belongs to that step alone. The
scratch prefix is deleted at the end.

Credentials come from the ``LUME_LAKE_*`` and ``LUME_DATABASE_URL`` settings
and are never printed.

Usage:
    python bench/duckdb_bucket.py [--table gold.procurements] [--key procurement_id]
        [--time-column published_at] [--value-column estimated_value]
        [--scale 1] [--memory-limit 512MB] [--threads 2] [--keep]
"""

import argparse
import json
import resource
import sys
import time
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from multiprocessing import get_context
from typing import Any
from urllib.parse import unquote, urlsplit

import boto3
import duckdb
from botocore.config import Config
from lume_common.settings import Settings

SCRATCH_PREFIX = "scratch/duckdb-bench/"
SPREAD_MONTHS = 24
ROW_GROUP_SIZE = 122_880
MIB = 1 << 20


@dataclass(frozen=True)
class LakeTarget:
    """Where and how DuckDB reaches the bucket."""

    endpoint: str
    use_ssl: bool
    region: str
    bucket: str
    access_key: str
    secret_key: str


def lake_target(settings: Settings) -> LakeTarget:
    """Build the bucket target from settings, failing when credentials are unset."""
    if settings.lake_access_key is None or settings.lake_secret_key is None:
        msg = "LUME_LAKE_ACCESS_KEY and LUME_LAKE_SECRET_KEY must be set"
        raise ValueError(msg)
    url = urlsplit(settings.lake_endpoint_url or "https://s3.amazonaws.com")
    return LakeTarget(
        endpoint=url.netloc,
        use_ssl=url.scheme == "https",
        region=settings.lake_region,
        bucket=settings.lake_bucket,
        access_key=settings.lake_access_key,
        secret_key=settings.lake_secret_key.get_secret_value(),
    )


def quote(value: str) -> str:
    """Return ``value`` as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def secret_sql(target: LakeTarget) -> str:
    """Return the CREATE SECRET statement for a path-style S3 endpoint."""
    return (
        "CREATE OR REPLACE SECRET lake (TYPE s3, "
        f"KEY_ID {quote(target.access_key)}, "
        f"SECRET {quote(target.secret_key)}, "
        f"REGION {quote(target.region)}, "
        f"ENDPOINT {quote(target.endpoint)}, "
        f"USE_SSL {str(target.use_ssl).lower()}, "
        "URL_STYLE 'path')"
    )


def dataset_prefix(name: str) -> str:
    """Return the object key prefix of a dataset under the scratch prefix."""
    return f"{SCRATCH_PREFIX}{name}/"


def dataset_url(target: LakeTarget, name: str) -> str:
    """Return the s3:// URL of a dataset under the scratch prefix."""
    return f"s3://{target.bucket}/{dataset_prefix(name).rstrip('/')}"


def postgres_secret_sql(database_url: str) -> str:
    """Return a CREATE SECRET statement for the Postgres in ``database_url``."""
    url = urlsplit(database_url)
    parts = {
        "HOST": url.hostname or "localhost",
        "PORT": str(url.port or 5432),
        "DATABASE": unquote(url.path.lstrip("/")),
        "USER": unquote(url.username or ""),
        "PASSWORD": unquote(url.password or ""),
    }
    fields = ", ".join(f"{name} {quote(value)}" for name, value in parts.items())
    return f"CREATE OR REPLACE SECRET source (TYPE postgres, {fields})"


def run_secret(con: Any, sql: str, what: str) -> None:
    """Run a statement that carries credentials, hiding them from any error."""
    try:
        con.execute(sql)
    except duckdb.Error:
        msg = f"could not {what}; details hidden because they may hold credentials"
        raise RuntimeError(msg) from None


def scaled_columns(key: str, time_column: str) -> list[str]:
    """Return the projection that makes copy ``i`` of a row unique and shifted.

    The key gets a ``-<i>`` suffix after the first copy, ``time_column`` moves
    back ``i % 24`` months and a ``month`` column (``YYYY-MM``) is added.
    """
    shifted = f"{time_column} - to_months(i % {SPREAD_MONTHS})"
    return [
        f"* EXCLUDE (i) REPLACE ({key} || CASE WHEN i = 0 THEN '' "
        f"ELSE '-' || i END AS {key}, {shifted} AS {time_column})",
        f"coalesce(strftime({shifted}, '%Y-%m'), 'unknown') AS month",
    ]


def peak_rss_mib() -> float:
    """Return the process peak resident set size in MiB."""
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = MIB if sys.platform == "darwin" else 1024
    return round(peak / divisor, 1)


def elapsed_ms(start: float) -> float:
    """Return milliseconds since ``start`` (a perf_counter value)."""
    return round((time.perf_counter() - start) * 1000, 1)


def connect(target: LakeTarget, memory_limit: str, threads: int) -> Any:
    """Open an in-memory DuckDB with httpfs and the lake secret loaded."""
    con = duckdb.connect(
        config={
            "memory_limit": memory_limit,
            "threads": threads,
        },
    )
    con.execute("SET enable_progress_bar = false")
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute("SET enable_external_file_cache = false")
    run_secret(con, secret_sql(target), "create the lake secret")
    return con


def write_phase(options: dict[str, Any], url: str) -> dict[str, Any]:
    """Copy the source table to month-partitioned Parquet; runs in a child."""
    settings = Settings.load()
    con = connect(lake_target(settings), options["memory_limit"], options["threads"])
    con.execute("INSTALL postgres")
    con.execute("LOAD postgres")
    run_secret(con, postgres_secret_sql(settings.database_url), "create the pg secret")
    run_secret(con, "ATTACH '' AS src (TYPE postgres, SECRET source)", "attach pg")
    copies = con.sql(
        "FROM range($scale) AS copies(i)", params={"scale": options["scale"]}
    )
    rows = con.table(f"src.{options['table']}").cross(copies)
    scaled = rows.project(
        ", ".join(scaled_columns(options["key"], options["time_column"]))
    )
    baseline = peak_rss_mib()
    start = time.perf_counter()
    scaled.write_parquet(
        url,
        compression="zstd",
        partition_by=["month"],
        row_group_size=ROW_GROUP_SIZE,
        overwrite=True,
    )
    ms = elapsed_ms(start)
    con.close()
    return {"ms": ms, "baseline_rss_mib": baseline, "peak_rss_mib": peak_rss_mib()}


def probe(rel: Any, options: dict[str, Any], kind: str, month: str, key: str) -> Any:
    """Return the relation a read probe of ``kind`` evaluates."""
    month_is = duckdb.ColumnExpression("month") == duckdb.ConstantExpression(month)
    key_is = duckdb.ColumnExpression(options["key"]) == duckdb.ConstantExpression(key)
    value = options["value_column"]
    probes: dict[str, Callable[[], Any]] = {
        "first_query": lambda: rel.aggregate(
            "max(month) FILTER (WHERE month <> 'unknown')"
        ),
        "pick_key": lambda: rel.filter(month_is).project(options["key"]).limit(1),
        "full_scan": lambda: rel.aggregate(
            f"count(*), sum({value}), count(DISTINCT {options['key']})"
        ),
        "one_month": lambda: rel.filter(month_is).aggregate(f"count(*), sum({value})"),
        "key_lookup": lambda: rel.filter(key_is),
        "key_lookup_in_month": lambda: rel.filter(month_is).filter(key_is),
    }
    return probes[kind]()


def probe_phase(
    options: dict[str, Any], url: str, kind: str, month: str = "", key: str = ""
) -> dict[str, Any]:
    """Time one read on a fresh connection; runs in a child process."""
    start = time.perf_counter()
    con = connect(
        lake_target(Settings.load()), options["memory_limit"], options["threads"]
    )
    connect_ms = elapsed_ms(start)
    baseline = peak_rss_mib()
    start = time.perf_counter()
    rel = con.read_parquet(f"{url}/**/*.parquet", hive_partitioning=True)
    rows = probe(rel, options, kind, month, key).fetchall()
    ms = elapsed_ms(start)
    con.close()
    return {
        "ms": ms,
        "connect_ms": connect_ms,
        "result_rows": len(rows),
        "first_row": [str(value) for value in rows[0][:3]] if rows else [],
        "baseline_rss_mib": baseline,
        "peak_rss_mib": peak_rss_mib(),
    }


def emit(record: dict[str, Any]) -> None:
    """Write one JSON line to stdout."""
    sys.stdout.write(json.dumps(record) + "\n")
    sys.stdout.flush()


def run_step(
    step: str, fn: Callable[..., dict[str, Any]], *args: Any
) -> dict[str, Any]:
    """Run ``fn`` in a fresh spawned process and print its JSON report."""
    context = get_context("spawn")
    with ProcessPoolExecutor(1, mp_context=context, max_tasks_per_child=1) as pool:
        result = pool.submit(fn, *args).result()
    emit({"step": step, **result})
    return result


def read_benchmarks(options: dict[str, Any], url: str) -> None:
    """Time each read in its own process."""
    first = run_step("first_query", probe_phase, options, url, "first_query")
    month = first["first_row"][0] if first["first_row"] else "None"
    if month == "None":
        msg = "no rows with a known month were written; nothing to read"
        raise SystemExit(msg)
    picked = run_step("pick_key", probe_phase, options, url, "pick_key", month)
    if not picked["first_row"] or picked["first_row"][0] == "None":
        msg = f"month {month} has no row with a key; nothing to look up"
        raise SystemExit(msg)
    key = picked["first_row"][0]
    for kind in ("full_scan", "one_month", "key_lookup", "key_lookup_in_month"):
        run_step(kind, probe_phase, options, url, kind, month, key)


def s3_client(target: LakeTarget) -> Any:
    """Return a path-style boto3 S3 client for the bucket."""
    scheme = "https" if target.use_ssl else "http"
    return boto3.client(
        "s3",
        endpoint_url=f"{scheme}://{target.endpoint}",
        region_name=target.region,
        aws_access_key_id=target.access_key,
        aws_secret_access_key=target.secret_key,
        config=Config(s3={"addressing_style": "path"}),
    )


def scratch_objects(target: LakeTarget, prefix: str) -> list[dict[str, Any]]:
    """Return every object under ``prefix``, which must be in the scratch area."""
    if not prefix.startswith(SCRATCH_PREFIX) or prefix == SCRATCH_PREFIX:
        msg = f"refusing to touch {prefix!r}: not a dataset under {SCRATCH_PREFIX}"
        raise ValueError(msg)
    pages = (
        s3_client(target)
        .get_paginator("list_objects_v2")
        .paginate(Bucket=target.bucket, Prefix=prefix)
    )
    return [item for page in pages for item in page.get("Contents", [])]


def delete_scratch(target: LakeTarget, prefix: str) -> int:
    """Delete every object under a scratch dataset prefix and return the count."""
    client = s3_client(target)
    keys = [{"Key": item["Key"]} for item in scratch_objects(target, prefix)]
    for start in range(0, len(keys), 1000):
        batch = keys[start : start + 1000]
        client.delete_objects(Bucket=target.bucket, Delete={"Objects": batch})
    return len(keys)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description="DuckDB on the lake bucket")
    parser.add_argument("--table", default="gold.procurements")
    parser.add_argument("--key", default="procurement_id")
    parser.add_argument("--time-column", default="published_at")
    parser.add_argument("--value-column", default="estimated_value")
    parser.add_argument("--scale", type=int, default=1)
    parser.add_argument("--memory-limit", default="512MB")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--keep", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    """Run the benchmark end to end."""
    options = vars(parse_args(argv))
    target = lake_target(Settings.load())
    name = options["table"].replace(".", "_")
    prefix = dataset_prefix(name)
    url = dataset_url(target, name)
    header = {key: options[key] for key in ("scale", "memory_limit", "threads")}
    emit({"duckdb": duckdb.__version__, **header})
    try:
        run_step("write", write_phase, options, url)
        objects = scratch_objects(target, prefix)
        size = sum(item.get("Size", 0) for item in objects)
        emit({"objects": len(objects), "mib": round(size / MIB, 2)})
        read_benchmarks(options, url)
    finally:
        if not options["keep"]:
            deleted = delete_scratch(target, prefix)
            remaining = len(scratch_objects(target, prefix))
            emit({"deleted": deleted, "remaining": remaining})


if __name__ == "__main__":
    main()
