"""``foz transform``: build silver and gold with ``dbt build``.

Before dbt runs, every registered dataset gets its bronze table created empty
when missing, so a source that was never loaded yields empty models instead of
a missing relation.

With ``--target lake`` dbt runs on DuckDB instead and reads the bronze Parquet
files in the lake bucket; Postgres is not touched. The ``lake`` profile output
reads FOZ_DBT_LAKE_* variables, which this command derives from the FOZ_LAKE_*
settings. FOZ_DBT_LAKE_PREFIX (a key prefix inside the bucket) and
FOZ_DBT_LAKE_ALLOW_EMPTY are read straight from the environment, not settings.
The prefix is a test-isolation knob that deployments leave unset. A bronze
source with no files fails the run unless FOZ_DBT_LAKE_ALLOW_EMPTY lets it read
as empty. A deployment may set it to a comma-separated list of bronze table
names, such as ``receita_cnpj__companies``, for the sources it never ingests; a
name that is no declared bronze source fails the run. ``true`` lets every
source be empty and is only for test isolation. What dbt builds is kept in the
DuckDB file FOZ_LAKE_DUCKDB_PATH, ``target/lake.duckdb`` of the dbt project by
default; ``:memory:`` is refused. On the lake target dbt first runs the
``create_lake_bronze_views`` operation, which points each bronze source at the
latest file of every partition, and then builds only the models tagged
``lake``, since the others are still written for Postgres. A ``--select`` that
matches no lake model fails the command. A selection that keeps a gold model
also builds every lake model that model reads (``+<model>``), so gold is never
built from silver another run wrote. dbt never installs an extension: httpfs
must already be in the extension directory, as ``python -m
foz_lake.duckdb_extensions`` leaves it.

Each lake run gets a run id (a ULID), passed to dbt as FOZ_DBT_LAKE_RUN_ID,
and its models write under ``silver/_runs/<run_id>/`` and, for the gold
candidate sets, ``gold/_runs/<run_id>/``, where no reader looks.
Only when ``dbt build`` exits 0, so every model and test passed, does the
command write a new publication record under ``silver/_published/`` that
points readers at the run's silver and gold files (see ``foz_lake.silver``).
A failed run publishes nothing and readers keep the last good release.

The dbt project lives in ``transform/`` at the repository root. Its profile
reads the connection from FOZ_DBT_* variables, which this command derives
from FOZ_DATABASE_URL, so the password never sits in a file. dbt's usage
tracking and version check are turned off: a transform never calls out.

FOZ_DBT_SAMPLE (true on either target) makes the gold ``relationships`` tests
warn instead of fail, for a database filled with capped samples whose child
rows may lack their parent; it is read straight from the environment and
production leaves it unset.
"""

import json
import os
import re
import secrets
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import parse_qsl, unquote, urlencode, urlsplit, urlunsplit

import click
import psycopg
from botocore.exceptions import BotoCoreError, ClientError
from foz_bronze.ddl import ensure_table, table_name
from foz_bronze.loader import connect
from foz_common.settings import Settings
from foz_ingest.registry import Registry, load_registry
from foz_ingest.runner import ULID_RANDOM_BITS, new_run_id, utc_now
from foz_lake import KeyExistsError, LakeClient, publish_silver
from foz_lake.silver import PublishConflictError, SilverStore
from psycopg import Connection

DBT_PROJECT = Path("transform")
DBT_PROJECT_FILE = "dbt_project.yml"
DEFAULT_PORT = 5432
DEFAULT_SSLMODE = "prefer"
DEFAULT_CONNECT_TIMEOUT = "10"
QUERY_PARAMETERS = {
    "sslmode": "FOZ_DBT_SSLMODE",
    "connect_timeout": "FOZ_DBT_CONNECT_TIMEOUT",
}
URL_FORMAT = "postgresql://user:password@host:port/db[?sslmode=&connect_timeout=]"
DEFAULT_TARGET = "default"
LAKE_TARGET = "lake"
TARGETS = (DEFAULT_TARGET, LAKE_TARGET)
ENDPOINT_SCHEMES = frozenset({"http", "https"})
DEFAULT_LAKE_ENDPOINT = "s3.amazonaws.com"
LAKE_TAG = "tag:lake"
GOLD_LAYER = "gold"
LIST_KEYS = "name resource_type fqn"
LAKE_OPERATION = "create_lake_bronze_views"
LAKE_DATABASE = Path("target") / "lake.duckdb"
PREFIX_VARIABLE = "FOZ_DBT_LAKE_PREFIX"
RUN_ID_VARIABLE = "FOZ_DBT_LAKE_RUN_ID"
PREFIX_PATTERN = re.compile(r"[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)*/?")
QUIET_ENV = {
    "DO_NOT_TRACK": "1",
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    "DBT_VERSION_CHECK": "false",
}

DbtRunner = Callable[[Sequence[str], Mapping[str, str]], int]
DbtLister = Callable[[Sequence[str], Mapping[str, str]], tuple[int, str, str]]
Connector = Callable[[str], Connection[Any]]
LakeFactory = Callable[[Settings], SilverStore]
IdFactory = Callable[[], str]


def new_lake_id() -> str:
    """Return a fresh ULID for a lake run or publication."""
    return new_run_id(utc_now(), secrets.randbits(ULID_RANDOM_BITS))


def lake_client(settings: Settings) -> SilverStore:
    """Return the lake client the publication record is written with."""
    return LakeClient.from_settings(settings)


def dbt_environment(database_url: str) -> dict[str, str]:
    """Return the FOZ_DBT_* variables the dbt profile reads for a URL.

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
        msg = f"FOZ_DATABASE_URL has an invalid port; expected {URL_FORMAT}"
        raise click.UsageError(msg) from error
    if (
        parts.scheme not in {"postgres", "postgresql"}
        or not parts.hostname
        or not parts.username
        or not database
    ):
        msg = f"FOZ_DATABASE_URL must be {URL_FORMAT}"
        raise click.UsageError(msg)
    environment = {
        "FOZ_DBT_HOST": parts.hostname,
        "FOZ_DBT_PORT": str(port),
        "FOZ_DBT_USER": unquote(parts.username),
        "FOZ_DBT_PASSWORD": unquote(parts.password or ""),
        "FOZ_DBT_DBNAME": unquote(database),
        "FOZ_DBT_SSLMODE": DEFAULT_SSLMODE,
        "FOZ_DBT_CONNECT_TIMEOUT": DEFAULT_CONNECT_TIMEOUT,
        **QUIET_ENV,
    }
    for name, value in parse_qsl(parts.query, keep_blank_values=True):
        if name not in QUERY_PARAMETERS:
            msg = f"FOZ_DATABASE_URL has unsupported parameter {name!r}"
            raise click.UsageError(msg)
        environment[QUERY_PARAMETERS[name]] = value
    return environment


def lake_prefix(value: str) -> str:
    """Return the key prefix with a trailing slash, or "" when there is none.

    Raises click.UsageError when it is not slash-separated segments of letters,
    digits, ``_``, ``.`` and ``-``, or when a segment is ``..``.
    """
    if not value:
        return ""
    if not PREFIX_PATTERN.fullmatch(value) or ".." in value.split("/"):
        msg = (
            f"{PREFIX_VARIABLE} must be segments of [A-Za-z0-9_.-] "
            "separated by '/', with no leading slash or '..'"
        )
        raise click.UsageError(msg)
    return value if value.endswith("/") else f"{value}/"


def lake_environment(
    settings: Settings, project_dir: Path, prefix: str = ""
) -> dict[str, str]:
    """Return the FOZ_DBT_LAKE_* variables the dbt ``lake`` output reads.

    The DuckDB file is FOZ_LAKE_DUCKDB_PATH, or ``target/lake.duckdb`` of the
    project, and its folder is created. Raises click.UsageError when the path is
    ``:memory:``, the lake credentials are missing, FOZ_LAKE_ENDPOINT_URL is not
    ``http(s)://host[:port]`` or the prefix is invalid.
    """
    if settings.lake_access_key is None or settings.lake_secret_key is None:
        msg = "FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
        raise click.UsageError(msg)
    key_prefix = lake_prefix(prefix)
    database = settings.lake_duckdb_path
    if database is None:
        database = str((project_dir / LAKE_DATABASE).resolve())
    if database.startswith(":memory:"):
        msg = (
            "FOZ_LAKE_DUCKDB_PATH cannot be :memory: for the lake target; "
            "use a file path"
        )
        raise click.UsageError(msg)
    Path(database).parent.mkdir(parents=True, exist_ok=True)
    endpoint = DEFAULT_LAKE_ENDPOINT
    use_ssl = "true"
    url_style = "vhost"
    if settings.lake_endpoint_url is not None:
        url = urlsplit(settings.lake_endpoint_url)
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
            raise click.UsageError(msg)
        endpoint = url.netloc
        use_ssl = "true" if url.scheme == "https" else "false"
        url_style = "path"
    return {
        "FOZ_DBT_LAKE_ENDPOINT": endpoint,
        "FOZ_DBT_LAKE_USE_SSL": use_ssl,
        "FOZ_DBT_LAKE_URL_STYLE": url_style,
        "FOZ_DBT_LAKE_PATH": database,
        "FOZ_DBT_LAKE_PREFIX": key_prefix,
        "FOZ_DBT_LAKE_ACCESS_KEY": settings.lake_access_key,
        "FOZ_DBT_LAKE_SECRET_KEY": settings.lake_secret_key.get_secret_value(),
        "FOZ_DBT_LAKE_REGION": settings.lake_region,
        "FOZ_DBT_LAKE_BUCKET": settings.lake_bucket,
        "FOZ_DBT_LAKE_MEMORY_LIMIT": settings.lake_duckdb_memory_limit,
        "FOZ_DBT_LAKE_THREADS": str(settings.lake_duckdb_threads),
        "FOZ_DBT_LAKE_TEMP_DIRECTORY": settings.lake_duckdb_temp_directory,
        "FOZ_DBT_LAKE_EXTENSION_DIRECTORY": (
            settings.lake_duckdb_extension_directory or ""
        ),
        **QUIET_ENV,
    }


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


def list_dbt(
    arguments: Sequence[str], environment: Mapping[str, str]
) -> tuple[int, str, str]:
    """Run dbt and return its exit code, its stdout and its stderr."""
    command = [dbt_executable(), *arguments]
    completed = subprocess.run(  # noqa: S603
        command,
        env={**os.environ, **environment},
        check=False,
        capture_output=True,
        text=True,
    )
    return completed.returncode, completed.stdout, completed.stderr


def lake_selectors(select: Sequence[str]) -> list[str]:
    """Return the selectors that keep ``select`` to the models tagged ``lake``."""
    words = [word for selector in select for word in selector.split()]
    return [f"{LAKE_TAG},{word}" for word in words] or [LAKE_TAG]


def lake_list_arguments(project_dir: Path, select: Sequence[str]) -> list[str]:
    """Return the ``dbt ls`` arguments that list the lake models ``select`` keeps."""
    arguments = [
        "ls",
        "--quiet",
        "--output",
        "json",
        "--output-keys",
        LIST_KEYS,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target",
        LAKE_TARGET,
    ]
    for selector in lake_selectors(select):
        arguments += ["--select", selector]
    return arguments


def lake_views_arguments(project_dir: Path) -> list[str]:
    """Return the ``dbt run-operation`` arguments that create the bronze views."""
    return [
        "run-operation",
        LAKE_OPERATION,
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
        "--target",
        LAKE_TARGET,
    ]


def dbt_arguments(
    project_dir: Path,
    full_refresh: bool,
    select: Sequence[str],
    target: str = DEFAULT_TARGET,
    parents: Sequence[str] = (),
) -> list[str]:
    """Return the ``dbt build`` arguments for a project folder and target."""
    arguments = [
        "build",
        "--project-dir",
        str(project_dir),
        "--profiles-dir",
        str(project_dir),
    ]
    if target != DEFAULT_TARGET:
        arguments += ["--target", target]
    if full_refresh:
        arguments.append("--full-refresh")
    selectors = (
        [*lake_selectors(select), *parents] if target == LAKE_TARGET else list(select)
    )
    for selector in selectors:
        arguments += ["--select", selector]
    return arguments


def connection_url(database_url: str, environment: Mapping[str, str]) -> str:
    """Return the URL with the sslmode and connect_timeout dbt will use."""
    query = urlencode(
        {
            "sslmode": environment["FOZ_DBT_SSLMODE"],
            "connect_timeout": environment["FOZ_DBT_CONNECT_TIMEOUT"],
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


@dataclass(frozen=True)
class LakeNode:
    """One node ``dbt ls`` listed for a lake selection."""

    name: str
    resource_type: str
    fqn: tuple[str, ...]

    @property
    def is_gold_model(self) -> bool:
        """Return whether the node is a model of the gold layer."""
        return self.resource_type == "model" and self.fqn[1:2] == (GOLD_LAYER,)


def parse_lake_nodes(output: str) -> list[LakeNode]:
    """Return the nodes of ``dbt ls --output json`` output, one JSON object a line.

    Raises click.ClickException when a line is not such an object.
    """
    nodes: list[LakeNode] = []
    for line in output.splitlines():
        if not line.strip():
            continue
        try:
            document = json.loads(line)
            node = LakeNode(
                name=str(document["name"]),
                resource_type=str(document["resource_type"]),
                fqn=tuple(str(part) for part in document["fqn"]),
            )
        except (ValueError, KeyError, TypeError) as error:
            msg = f"dbt ls printed an unexpected line: {line.strip()!r}"
            raise click.ClickException(msg) from error
        nodes.append(node)
    return nodes


def gold_parent_selectors(
    select: Sequence[str], nodes: Sequence[LakeNode]
) -> list[str]:
    """Return the selectors adding the lake parents of every selected gold model.

    Empty when nothing is selected, since a full run already builds every parent.
    """
    if not select:
        return []
    names = sorted({node.name for node in nodes if node.is_gold_model})
    return [f"{LAKE_TAG},+{name}" for name in names]


def lake_nodes(
    lister: DbtLister,
    project_dir: Path,
    select: Sequence[str],
    environment: Mapping[str, str],
) -> list[LakeNode]:
    """Return the nodes tagged ``lake`` that ``select`` keeps.

    Only stdout is parsed, so warnings dbt prints on stderr do not break the
    listing. Raises click.ClickException with both streams when it cannot list
    them.
    """
    code, output, errors = lister(lake_list_arguments(project_dir, select), environment)
    if code != 0:
        printed = "\n".join(text.strip() for text in (output, errors) if text.strip())
        msg = f"dbt could not list the lake models (exit {code}):\n{printed}"
        raise click.ClickException(msg)
    return parse_lake_nodes(output)


@dataclass(frozen=True)
class LakeTools:
    """What the lake target needs besides dbt: a lister, the lake and ids."""

    lister: DbtLister = list_dbt
    store: LakeFactory = lake_client
    new_id: IdFactory = new_lake_id


LAKE_TOOLS = LakeTools()


def publish_lake_run(
    lake: LakeFactory,
    settings: Settings,
    run_id: str,
    new_id: IdFactory,
    root: str,
) -> None:
    """Publish the silver and gold files of a lake run that passed every test.

    Raises click.ClickException when the lake cannot be read or written.
    """
    try:
        release = publish_silver(lake(settings), run_id, new_id, root)
    except (
        BotoCoreError,
        ClientError,
        KeyExistsError,
        PublishConflictError,
        ValueError,
    ) as error:
        msg = f"cannot publish silver run {run_id}: {failure_reason(error)}"
        raise click.ClickException(msg) from error
    if release is None:
        click.echo(f"run {run_id} wrote no silver or gold file; nothing to publish")
        return
    click.echo(
        f"published silver run {run_id} as {release.publish_id} "
        f"({len(release.files)} datasets)"
    )


def transform_command(
    runner: DbtRunner = run_dbt,
    settings: Callable[[], Settings] = Settings.load,
    registry: Callable[[], Registry] = load_registry,
    connector: Connector = connect,
    lake: LakeTools = LAKE_TOOLS,
) -> click.Command:
    """Build the ``foz transform`` command over a dbt runner and the lake tools."""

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
    @click.option(
        "--target",
        type=click.Choice(TARGETS),
        default=DEFAULT_TARGET,
        show_default=True,
        help=(
            "default builds in Postgres; lake runs dbt on DuckDB over the bucket "
            "and builds only the models tagged lake, narrowed by --select, which "
            "must match one. A bronze source with no files fails the run unless "
            "FOZ_DBT_LAKE_ALLOW_EMPTY names it in a comma-separated list; true "
            "allows every source and, like FOZ_DBT_LAKE_PREFIX, is only for test "
            "isolation."
        ),
    )
    def transform(
        project_dir: Path | None,
        full_refresh: bool,
        select: tuple[str, ...],
        target: str,
    ) -> None:
        """Build silver and gold from bronze with dbt build, tests included."""
        folder = project_dir or default_project_dir(Path.cwd())
        loaded = settings()
        run_id = lake.new_id()
        parents: list[str] = []
        if target == LAKE_TARGET:
            environment = lake_environment(
                loaded, folder, os.environ.get(PREFIX_VARIABLE, "")
            )
            environment[RUN_ID_VARIABLE] = run_id
        else:
            environment = dbt_environment(loaded.database_url)
            ensure_bronze_tables(
                registry(),
                connection_url(loaded.database_url, environment),
                connector,
            )
        if target == LAKE_TARGET:
            nodes = lake_nodes(lake.lister, folder, select, environment)
            parents = gold_parent_selectors(select, nodes)
            lake_models = len(nodes)
            if select and not lake_models:
                names = " ".join(f"'{selector}'" for selector in select)
                msg = (
                    f"--select {names} matches no model tagged lake; "
                    "only models tagged lake run on the lake target"
                )
                raise click.ClickException(msg)
            code = runner(lake_views_arguments(folder), environment)
            if code != 0:
                raise SystemExit(code)
            if not lake_models:
                click.echo("no models tagged lake yet; only the bronze views exist")
                return
        code = runner(
            dbt_arguments(folder, full_refresh, select, target, parents), environment
        )
        if code != 0:
            raise SystemExit(code)
        if target == LAKE_TARGET:
            publish_lake_run(
                lake.store, loaded, run_id, lake.new_id, environment[PREFIX_VARIABLE]
            )

    return transform
