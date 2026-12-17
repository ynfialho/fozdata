"""DuckDB connections that read and write Parquet on the lake bucket."""

from urllib.parse import urlsplit

import duckdb
from foz_common.settings import Settings

DEFAULT_ENDPOINT = "https://s3.amazonaws.com"
SETUP_STATEMENTS = (
    "SET enable_progress_bar = false",
    "INSTALL httpfs",
    "LOAD httpfs",
    "SET enable_external_file_cache = true",
    "SET parquet_metadata_cache = true",
)


class LakeConnectionError(RuntimeError):
    """DuckDB could not be configured for the lake; the message holds no secret."""


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _secret_sql(settings: Settings) -> str:
    if settings.lake_access_key is None or settings.lake_secret_key is None:
        msg = "FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
        raise LakeConnectionError(msg)
    endpoint = urlsplit(settings.lake_endpoint_url or DEFAULT_ENDPOINT)
    use_ssl = "true" if endpoint.scheme == "https" else "false"
    return (
        "CREATE OR REPLACE SECRET lake (TYPE s3, "
        f"KEY_ID {_quote(settings.lake_access_key)}, "
        f"SECRET {_quote(settings.lake_secret_key.get_secret_value())}, "
        f"REGION {_quote(settings.lake_region)}, "
        f"ENDPOINT {_quote(endpoint.netloc)}, "
        f"USE_SSL {use_ssl}, "
        "URL_STYLE 'path')"
    )


def lake_url(settings: Settings, path: str) -> str:
    """Return the s3:// URL of ``path`` inside the lake bucket."""
    return f"s3://{settings.lake_bucket}/{path.lstrip('/')}"


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB that reads and writes the lake bucket."""
    secret = _secret_sql(settings)
    con = duckdb.connect(
        config={
            "memory_limit": settings.lake_duckdb_memory_limit,
            "threads": settings.lake_duckdb_threads,
        },
    )
    try:
        for statement in SETUP_STATEMENTS:
            con.execute(statement)
        con.execute(secret)
    except duckdb.Error:
        con.close()
        msg = "could not configure DuckDB for the lake; details hidden"
        raise LakeConnectionError(msg) from None
    return con
