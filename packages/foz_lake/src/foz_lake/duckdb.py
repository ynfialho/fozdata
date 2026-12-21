"""DuckDB connections that read and write Parquet on the lake bucket."""

from typing import Any
from urllib.parse import urlsplit

import duckdb
from foz_common.errors import FozError
from foz_common.settings import Settings

INSTALL_COMMAND = "python -m foz_lake.duckdb_extensions"
LAKE_EXTENSIONS = ("httpfs",)
ENDPOINT_SCHEMES = frozenset({"http", "https"})
SETUP_STATEMENTS = (
    "SET enable_progress_bar = false",
    "SET enable_external_file_cache = true",
    "SET parquet_metadata_cache = true",
)


class LakeConnectionError(FozError, RuntimeError):
    """DuckDB could not be configured for the lake; the message holds no secret."""


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _endpoint_options(endpoint_url: str | None) -> list[str]:
    if endpoint_url is None:
        return []
    url = urlsplit(endpoint_url)
    if (
        url.scheme not in ENDPOINT_SCHEMES
        or not url.hostname
        or url.path not in {"", "/"}
        or url.query
        or url.fragment
        or url.username is not None
    ):
        msg = (
            "FOZ_LAKE_ENDPOINT_URL must be http(s)://host[:port] "
            "with no path, query or credentials"
        )
        raise LakeConnectionError(msg)
    use_ssl = "true" if url.scheme == "https" else "false"
    return [
        f"ENDPOINT {_quote(url.netloc)}",
        f"USE_SSL {use_ssl}",
        "URL_STYLE 'path'",
    ]


def _secret_sql(settings: Settings) -> str:
    if settings.lake_access_key is None or settings.lake_secret_key is None:
        msg = "FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
        raise LakeConnectionError(msg)
    options = [
        "TYPE s3",
        f"KEY_ID {_quote(settings.lake_access_key)}",
        f"SECRET {_quote(settings.lake_secret_key.get_secret_value())}",
        f"REGION {_quote(settings.lake_region)}",
        *_endpoint_options(settings.lake_endpoint_url),
    ]
    return f"CREATE OR REPLACE SECRET lake ({', '.join(options)})"


def extension_config(settings: Settings) -> dict[str, Any]:
    """Return the DuckDB config that pins where extensions are read from."""
    config: dict[str, Any] = {
        "autoinstall_known_extensions": False,
        "autoload_known_extensions": False,
    }
    if settings.lake_duckdb_extension_directory is not None:
        config["extension_directory"] = settings.lake_duckdb_extension_directory
    return config


def lake_url(settings: Settings, path: str) -> str:
    """Return the s3:// URL of ``path`` inside the lake bucket."""
    return f"s3://{settings.lake_bucket}/{path.lstrip('/')}"


def _load_extensions(con: duckdb.DuckDBPyConnection) -> None:
    for name in LAKE_EXTENSIONS:
        try:
            con.execute(f"LOAD {name}")
        except duckdb.IOException as error:
            msg = f"DuckDB extension {name} is not installed; run `{INSTALL_COMMAND}`"
            raise LakeConnectionError(msg) from error


def _create_secret(con: duckdb.DuckDBPyConnection, secret: str) -> bool:
    try:
        con.execute(secret)
    except duckdb.Error:
        return False
    return True


def connect(settings: Settings) -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB that reads and writes the lake bucket."""
    secret = _secret_sql(settings)
    con = duckdb.connect(
        config={
            "memory_limit": settings.lake_duckdb_memory_limit,
            "threads": settings.lake_duckdb_threads,
            "temp_directory": settings.lake_duckdb_temp_directory,
            **extension_config(settings),
        },
    )
    try:
        for statement in SETUP_STATEMENTS:
            con.execute(statement)
        _load_extensions(con)
        secret_created = _create_secret(con, secret)
    except BaseException:
        con.close()
        raise
    if not secret_created:
        con.close()
        msg = "could not create the DuckDB lake secret; details hidden"
        raise LakeConnectionError(msg)
    return con
