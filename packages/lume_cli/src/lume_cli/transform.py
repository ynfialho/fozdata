"""``lume transform``: build silver and gold with ``dbt build``.

Before dbt runs, every registered dataset gets its bronze table created empty
when missing, so a source that was never loaded yields empty models instead of
a missing relation.

The dbt project lives in ``transform/`` at the repository root. Its profile
reads the connection from LUME_DBT_* variables, which this command derives
from LUME_DATABASE_URL, so the password never sits in a file. dbt's usage
tracking and version check are turned off: a transform never calls out.
"""

import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit

import click
import psycopg
from lume_bronze.ddl import ensure_table, table_name
from lume_bronze.loader import connect
from lume_common.settings import Settings
from lume_ingest.registry import Registry, load_registry
from psycopg import Connection

DBT_PROJECT = Path("transform")
DBT_PROJECT_FILE = "dbt_project.yml"
DEFAULT_PORT = 5432
DEFAULT_SSLMODE = "prefer"
DEFAULT_CONNECT_TIMEOUT = "10"
QUERY_PARAMETERS = {
    "sslmode": "LUME_DBT_SSLMODE",
    "connect_timeout": "LUME_DBT_CONNECT_TIMEOUT",
}
URL_FORMAT = "postgresql://user:password@host:port/db[?sslmode=&connect_timeout=]"
QUIET_ENV = {
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
}

DbtRunner = Callable[[Sequence[str], Mapping[str, str]], int]
Connector = Callable[[str], Connection[Any]]


def dbt_environment(database_url: str) -> dict[str, str]:
    """Return the LUME_DBT_* variables the dbt profile reads for a URL.

    ``sslmode`` and ``connect_timeout`` query parameters pass through to the
    profile. Raises click.UsageError when the URL is not a postgres URL with a
    host, a valid port, a user and a database name, or carries any other
    query parameter.
    """
    parts = urlsplit(database_url)
    database = parts.path.lstrip("/")
    try:
        port = parts.port or DEFAULT_PORT
    except ValueError as error:
        msg = f"LUME_DATABASE_URL has an invalid port; expected {URL_FORMAT}"
        raise click.UsageError(msg) from error
    if (
        parts.scheme not in {"postgres", "postgresql"}
        or not parts.hostname
        or not parts.username
        or not database
    ):
        msg = f"LUME_DATABASE_URL must be {URL_FORMAT}"
        raise click.UsageError(msg)
    environment = {
        "LUME_DBT_HOST": parts.hostname,
        "LUME_DBT_PORT": str(port),
        "LUME_DBT_USER": unquote(parts.username),
        "LUME_DBT_PASSWORD": unquote(parts.password or ""),
        "LUME_DBT_DBNAME": unquote(database),
        "LUME_DBT_SSLMODE": DEFAULT_SSLMODE,
        "LUME_DBT_CONNECT_TIMEOUT": DEFAULT_CONNECT_TIMEOUT,
        **QUIET_ENV,
    }
    for name, value in parse_qsl(parts.query, keep_blank_values=True):
        if name not in QUERY_PARAMETERS:
            msg = f"LUME_DATABASE_URL has unsupported parameter {name!r}"
            raise click.UsageError(msg)
        environment[QUERY_PARAMETERS[name]] = value
    return environment


def default_project_dir(start: Path) -> Path:
    """Return ``transform`` of the nearest ancestor of start that has the project.

    Raises click.UsageError when no ancestor has it.
    """
    for folder in (start, *start.parents):
        candidate = folder / DBT_PROJECT
        if (candidate / DBT_PROJECT_FILE).is_file():
            return candidate
    msg = f"no {DBT_PROJECT / DBT_PROJECT_FILE} above {start}; pass --project-dir"
    raise click.UsageError(msg)


def dbt_executable() -> str:
    """Return the dbt next to this Python, or the one on PATH."""
    beside = Path(sys.executable).parent / "dbt"
    if beside.is_file():
        return str(beside)
    found = shutil.which("dbt")
    if found is None:
        msg = "dbt is not installed; run uv sync"
        raise click.ClickException(msg)
    return found


def run_dbt(arguments: Sequence[str], environment: Mapping[str, str]) -> int:
    """Run dbt with ``arguments`` on top of the current environment."""
    command = [dbt_executable(), *arguments]
    completed = subprocess.run(  # noqa: S603
        command, env={**os.environ, **environment}, check=False
    )
    return completed.returncode


def dbt_arguments(
    project_dir: Path, full_refresh: bool, select: Sequence[str]
) -> list[str]:
    """Return the ``dbt build`` arguments for a project folder."""
    arguments = [
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
    ]
    if full_refresh:
        arguments.append("--full-refresh")
    for selector in select:
        arguments += ["--select", selector]
    return arguments


def connection_url(database_url: str, environment: Mapping[str, str]) -> str:
    """Return the URL with the sslmode and connect_timeout dbt will use."""
    query = urlencode(
        {
            "sslmode": environment["LUME_DBT_SSLMODE"],
            "connect_timeout": environment["LUME_DBT_CONNECT_TIMEOUT"],
        }
    )
    return urlunsplit(urlsplit(database_url)._replace(query=query))


def failure_reason(error: Exception) -> str:
    """Return the first line of an error, or its type when the message is empty."""
    lines = str(error).strip().splitlines()
    return lines[0] if lines else type(error).__name__


def ensure_bronze_tables(
    registry: Registry, database_url: str, connector: Connector
) -> None:
    """Create the empty bronze table of every registered dataset still missing.

    Existing tables are left as they are. Broken sources and datasets whose
    table name is invalid are skipped with a warning on stderr, and no
    connection opens when nothing valid is registered. Raises
    click.ClickException when Postgres cannot be reached or a table cannot be
    created.
    """
    for name, reason in sorted(registry.broken.items()):
        click.echo(f"warning: skipping broken source {name!r}: {reason}", err=True)
    tables: list[tuple[str, str]] = []
    for source in registry.sources.values():
        for dataset in source.datasets:
            try:
                table_name(source.name, dataset.name)
            except ValueError as error:
                click.echo(
                    f"warning: skipping {source.name}/{dataset.name}: {error}",
                    err=True,
                )
            else:
                tables.append((source.name, dataset.name))
    if not tables:
        return
    try:
        connection = connector(database_url)
    except psycopg.Error as error:
        msg = f"cannot connect to Postgres: {failure_reason(error)}"
        raise click.ClickException(msg) from error
    with connection:
        for source, dataset in tables:
            try:
                ensure_table(connection, source, dataset)
            except psycopg.Error as error:
                msg = (
                    f"cannot create bronze table {table_name(source, dataset)}: "
                    f"{failure_reason(error)}"
                )
                raise click.ClickException(msg) from error


def transform_command(
    runner: DbtRunner = run_dbt,
    settings: Callable[[], Settings] = Settings.load,
    registry: Callable[[], Registry] = load_registry,
    connector: Connector = connect,
) -> click.Command:
    """Build the ``lume transform`` command over a dbt runner."""

    @click.command(name="transform")
    @click.option(
        "--project-dir",
        type=click.Path(file_okay=False, path_type=Path),
        help=f"dbt project. Defaults to the nearest {DBT_PROJECT} above here.",
    )
    @click.option(
        "--full-refresh",
        is_flag=True,
        help="Rebuild gold tables from scratch; row_id values are renumbered.",
    )
    @click.option("--select", multiple=True, help="dbt node selector; may be repeated.")
    def transform(
        project_dir: Path | None, full_refresh: bool, select: tuple[str, ...]
    ) -> None:
        """Build silver and gold from bronze with dbt build, tests included."""
        folder = project_dir or default_project_dir(Path.cwd())
        database_url = settings().database_url
        environment = dbt_environment(database_url)
        ensure_bronze_tables(
            registry(), connection_url(database_url, environment), connector
        )
        code = runner(dbt_arguments(folder, full_refresh, select), environment)
        if code != 0:
            raise SystemExit(code)

    return transform
