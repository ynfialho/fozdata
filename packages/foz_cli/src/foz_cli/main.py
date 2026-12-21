"""The ``foz`` command line."""

import importlib
import json
from collections.abc import Callable
from contextlib import AbstractContextManager, ExitStack
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import click
from botocore.exceptions import (
    ClientError,
    HTTPClientError,
    NoCredentialsError,
    PartialCredentialsError,
)
from botocore.exceptions import ConnectionError as BotocoreConnectionError
from foz_api.settings import ApiSettings
from foz_bronze.loader import BronzeLoader, LoadResult, connect
from foz_bronze.parquet import BronzeParquet, ParquetFactory, parquet_from_settings
from foz_common.clock import zone_of
from foz_common.errors import FozError
from foz_common.logging import configure_logging
from foz_common.settings import Settings
from foz_common.types import Partition
from foz_ingest.contract import Dataset, Source
from foz_ingest.manifest import Lake
from foz_ingest.registry import (
    Registry,
    RegistryError,
    load_registry,
    ordered_datasets,
)
from foz_ingest.runner import PartitionResult, Runner, RunnerConfig
from foz_lake import LakeClient
from foz_lake.duckdb import LakeConnectionError
from psycopg import Connection, OperationalError
from pydantic_core import ValidationError
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import TimeoutError as RedisTimeoutError

from foz_cli.bench import bench_command
from foz_cli.export_worker import export_worker_command, redis_from_settings
from foz_cli.history import history_command
from foz_cli.ingest_options import CASSETTE_DIR, IngestOptions, cassette_path
from foz_cli.keys import DsnFactory, dsn_from_settings, keys_command
from foz_cli.lake_gc import lake_command
from foz_cli.prune import prune_command
from foz_cli.publish import publish_command
from foz_cli.snapshot import Stores, snapshot_command
from foz_cli.transform import transform_command
from foz_cli.verify.command import verify_command
from foz_cli.verify.context import ApiFactory, Context, WebFactory
from foz_cli.verify.local_api import local_api
from foz_cli.verify.web_site import portal

RegistryLoader = Callable[[], Registry]
LakeFactory = Callable[[], Lake]
ConnectionFactory = Callable[[], Connection[Any]]
DATE_FORMAT = "%Y-%m-%d"
UNHEALTHY = frozenset({"failed", "blocked"})
EXIT_UNHEALTHY = 1
SETTINGS_PREFIXES = {
    Settings.__name__: Settings.model_config.get("env_prefix", ""),
    ApiSettings.__name__: ApiSettings.model_config.get("env_prefix", ""),
}


def _one_line(text: str) -> str:
    return " ".join(text.split())


def _first_line(error: BaseException) -> str:
    lines = str(error).strip().splitlines()
    return lines[0] if lines else type(error).__name__


def _host(error: BaseException) -> str | None:
    url = getattr(error, "kwargs", {}).get("endpoint_url")
    if not isinstance(url, str):
        return None
    parts = urlsplit(url)
    if not parts.hostname:
        return None
    return parts.hostname if parts.port is None else f"{parts.hostname}:{parts.port}"


def _settings_problems(error: ValidationError) -> str | None:
    if not error.title.endswith("Settings"):
        return None
    prefix = SETTINGS_PREFIXES.get(error.title, "")
    problems: list[str] = []
    for item in error.errors(include_url=False, include_input=False):
        name = "_".join(str(part) for part in item["loc"]).upper()
        message = item["msg"].removeprefix("Value error, ")
        problems.append(f"{prefix}{name}: {message}" if name else message)
    return "invalid settings: " + "; ".join(problems)


def _lake_unreachable(error: BaseException) -> str:
    host = _host(error)
    return "cannot reach the lake" + ("" if host is None else f" at {host}")


def _lake_refused(error: ClientError) -> str:
    code = error.response.get("Error", {}).get("Code", "unknown")
    return f"the lake refused {error.operation_name}: {code}"


Describer = Callable[[Any], str | None]
Kind = type[Exception] | tuple[type[Exception], ...]
DESCRIBERS: tuple[tuple[Kind, Describer], ...] = (
    (LakeConnectionError, lambda error: f"cannot open the lake: {_first_line(error)}"),
    (FozError, lambda error: _one_line(str(error)) or type(error).__name__),
    (ValidationError, _settings_problems),
    (
        OperationalError,
        lambda error: f"cannot connect to Postgres: {_first_line(error)}",
    ),
    (
        (NoCredentialsError, PartialCredentialsError),
        lambda _error: (
            "the lake credentials are missing: set FOZ_LAKE_ACCESS_KEY "
            "and FOZ_LAKE_SECRET_KEY"
        ),
    ),
    ((BotocoreConnectionError, HTTPClientError), _lake_unreachable),
    (ClientError, _lake_refused),
    (
        (RedisConnectionError, RedisTimeoutError),
        lambda error: f"cannot connect to Valkey: {_first_line(error)}",
    ),
)


def describe_failure(error: Exception) -> str | None:
    """Return the one-line message for an expected failure, or None for a bug."""
    for kind, describer in DESCRIBERS:
        if isinstance(error, kind) and (message := describer(error)) is not None:
            return message
    return None


def boundary(error: Exception) -> click.ClickException | None:
    """Return the click error that reports ``error``, or None to let it escape.

    Only expected failures are reported: every ``FozError``, an invalid
    setting, an unreachable Postgres or lake, a refused lake request. Anything
    else is a bug and keeps its traceback. Messages name a variable or a host,
    never a secret or a full URL.
    """
    message = describe_failure(error)
    return None if message is None else click.ClickException(message)


class FozGroup(click.Group):
    """The command group that turns expected failures into one-line errors."""

    def invoke(self, ctx: click.Context) -> Any:
        """Run the command; report an expected failure and exit 1."""
        try:
            return super().invoke(ctx)
        except Exception as error:
            failure = boundary(error)
            if failure is None:
                raise
            raise failure from None


def lake_from_settings() -> Lake:
    """Return the lake configured by FOZ_LAKE_* settings."""
    return LakeClient.from_settings(Settings.load())


def timezone_from_settings() -> str:
    """Return the timezone configured by FOZ_TIMEZONE."""
    return Settings.load().timezone


def connection_from_settings() -> Connection[Any]:
    """Return a connection to the database configured by FOZ_DATABASE_URL."""
    return connect(Settings.load().database_url)


def print_load_result(result: LoadResult) -> None:
    """Print a load result as one JSON line on stdout."""
    print(json.dumps(result.log_record()), flush=True)


def print_result(result: PartitionResult) -> None:
    """Print a partition result as one JSON line on stdout."""
    print(json.dumps(result.log_record()), flush=True)


def print_no_partitions(
    source: str, dataset: str, options: IngestOptions, today: date
) -> None:
    """Print, as one JSON line, that a dataset had nothing to fetch."""
    record = {
        "source": source,
        "dataset": dataset,
        "status": "no_partitions",
        "note": f"no partition of {options.first}..{options.last} "
        f"can be fetched on {today}",
    }
    print(json.dumps(record), flush=True)


def source_hosts(source: Source) -> frozenset[str]:
    """Return the hosts of every HTTP config of a source and its datasets."""
    configs = [source.http_config] + [
        dataset.http_config
        for dataset in source.datasets
        if dataset.http_config is not None
    ]
    return frozenset(
        host for config in configs if (host := urlsplit(config.base_url).hostname)
    )


def cassette_player(
    root: Path, hosts: frozenset[str]
) -> Callable[[Partition], AbstractContextManager[object]]:
    """Return a hook replaying each partition's HTTP from a recorded cassette.

    The cassette of a partition is ``<root>/<source>/<dataset>/<key>.yaml``.
    Requests to ``hosts`` must be in it, and nothing is recorded. Requests to
    other hosts, such as the lake, are passed through untouched.
    """
    vcr = importlib.import_module("vcr")

    def only_source_hosts(request: Any) -> Any:
        return request if request.host in hosts else None

    player = vcr.VCR(record_mode="none", before_record_request=only_source_hosts)

    def play(partition: Partition) -> AbstractContextManager[object]:
        cassette = cassette_path(root, partition)
        if not cassette.is_file():
            msg = f"no cassette at {cassette}"
            raise FileNotFoundError(msg)
        return player.use_cassette(str(cassette))

    return play


def _sources_epilog(registry: Registry) -> str:
    lines = [
        f"  {name}: {', '.join(dataset.name for dataset in source.datasets)}"
        for name, source in sorted(registry.sources.items())
    ]
    lines += [
        f"  {name}: BROKEN ({reason})"
        for name, reason in sorted(registry.broken.items())
    ]
    if not lines:
        return "No sources are registered."
    return "\b\nRegistered sources and their datasets:\n" + "\n".join(lines)


def _chosen(registry: Registry, source: str) -> Source:
    if source in registry.broken:
        msg = f"source {source!r} is broken: {registry.broken[source]}"
        raise click.ClickException(msg)
    return registry.sources[source]


@dataclass(frozen=True)
class Providers:
    """Where the commands that reach other services get them from."""

    dsn: DsnFactory = dsn_from_settings
    api: ApiFactory = local_api
    web: WebFactory = portal
    parquet: ParquetFactory = parquet_from_settings


def build_cli(
    load: RegistryLoader = load_registry,
    lake_factory: LakeFactory = lake_from_settings,
    config: RunnerConfig | None = None,
    connection_factory: ConnectionFactory = connection_from_settings,
    providers: Providers | None = None,
) -> click.Group:
    """Build the ``foz`` command group over the registered sources.

    Sources that fail to load are listed as broken in ``foz ingest --help``
    and refused with a clear message, instead of breaking the whole command.
    """
    registry = load()
    provided = providers or Providers()
    names = sorted({*registry.sources, *registry.broken})
    base = config or RunnerConfig()

    @click.group(cls=FozGroup)
    def cli() -> None:
        """Foz Data command line."""

    @cli.command(epilog=_sources_epilog(registry))
    @click.argument("source", type=click.Choice(names))
    @click.argument("dataset", required=False)
    @click.option(
        "--since",
        type=click.DateTime([DATE_FORMAT]),
        help="First day. Defaults to --until.",
    )
    @click.option(
        "--until",
        type=click.DateTime([DATE_FORMAT]),
        help="Last day, inclusive. Defaults to --since.",
    )
    @click.option(
        "--today",
        type=click.DateTime([DATE_FORMAT]),
        help="Day the sources and lookback windows treat as today. Defaults to "
        "the system date, or with --cassette to the cassettes' recorded_on.",
    )
    @click.option("--force", is_flag=True, help="Redo partitions already complete.")
    @click.option(
        "--cassette",
        is_flag=True,
        help="Replay HTTP from <dir>/<source>/<dataset>/<partition>.yaml cassettes.",
    )
    @click.option(
        "--cassette-dir",
        type=click.Path(file_okay=False, path_type=Path),
        help=f"Cassette folder. Defaults to the nearest {CASSETTE_DIR} above here.",
    )
    @click.option(
        "--max-records",
        type=click.IntRange(min=1),
        help="Stop each partition after this many records and complete it with "
        "them: a sample, for small environments. Off by default.",
    )
    def ingest(source: str, dataset: str | None, **params: Any) -> None:
        """Write SOURCE partitions to the lake; all datasets unless DATASET."""
        options = IngestOptions(**params)
        chosen = _chosen(registry, source)
        selected = None if dataset is None else [dataset]
        try:
            ordered_datasets(chosen, selected)
        except RegistryError as error:
            raise click.UsageError(str(error)) from error
        if options.last < options.first:
            msg = "--until must not be before --since"
            raise click.UsageError(msg)
        run_config = options.runner_config(replace(base, on_result=print_result))
        root = options.cassette_root()
        if root is not None:
            run_config = replace(
                run_config, around_partition=cassette_player(root, source_hosts(chosen))
            )
        runner = Runner(lake_factory(), run_config)
        days = {
            planned.name: runner.today(chosen, planned, options.first, options.last)
            for planned in ordered_datasets(chosen, selected)
        }
        results = runner.run(
            chosen, selected, options.first, options.last, force=options.force
        )
        ran = {result.partition.dataset for result in results}
        for name, day in days.items():
            if name not in ran:
                print_no_partitions(source, name, options, day)
        if any(result.status in UNHEALTHY for result in results):
            raise SystemExit(EXIT_UNHEALTHY)

    cli.add_command(
        _load_command(
            registry, names, lake_factory, connection_factory, provided.parquet
        )
    )
    context = Context(
        cli,
        registry,
        lake_factory,
        connection_factory,
        base,
        provided.api,
        provided.web,
        parquet=provided.parquet,
    )
    cli.add_command(verify_command(context))
    cli.add_command(transform_command())
    cli.add_command(publish_command(connection_factory))
    cli.add_command(history_command(connection_factory))
    cli.add_command(prune_command(connection_factory))
    cli.add_command(keys_command(provided.dsn))
    cli.add_command(lake_command())
    stores = Stores(provided.dsn)
    cli.add_command(snapshot_command(stores))
    cli.add_command(export_worker_command(stores))
    cli.add_command(bench_command(stores, redis_from_settings, timezone_from_settings))

    return cli


def _load_command(
    registry: Registry,
    names: list[str],
    lake_factory: LakeFactory,
    connection_factory: ConnectionFactory,
    parquet_factory: ParquetFactory,
) -> click.Command:
    @click.command(name="load", epilog=_sources_epilog(registry))
    @click.argument("source", type=click.Choice(names))
    @click.argument("dataset")
    @click.option("--since", type=click.DateTime([DATE_FORMAT]), required=True)
    @click.option(
        "--until",
        type=click.DateTime([DATE_FORMAT]),
        help="Last day, inclusive. Defaults to --since.",
    )
    @click.option(
        "--parquet/--no-parquet",
        default=True,
        show_default=True,
        help="Also write each partition to bronze/<source>/<dataset>/"
        "<partition_key>/<run_id>.parquet on the lake.",
    )
    def load_command(
        source: str,
        dataset: str,
        since: datetime,
        until: datetime | None,
        *,
        parquet: bool,
    ) -> None:
        """Load the last complete lake run of DATASET partitions into bronze."""
        chosen = _chosen(registry, source)
        try:
            (selected,) = ordered_datasets(chosen, [dataset])
        except RegistryError as error:
            raise click.UsageError(str(error)) from error
        first = since.date()
        last = first if until is None else until.date()
        if last < first:
            msg = "--until must not be before --since"
            raise click.UsageError(msg)
        with ExitStack() as stack:
            connection = stack.enter_context(connection_factory())
            store = _open_parquet(stack, parquet_factory) if parquet else None
            loader = BronzeLoader(lake_factory(), connection, store)
            results = _load_partitions(loader, selected, first, last)
        if any(result.status == "failed" for result in results):
            raise SystemExit(EXIT_UNHEALTHY)

    return load_command


def _open_parquet(stack: ExitStack, factory: ParquetFactory) -> BronzeParquet:
    try:
        return stack.enter_context(factory())
    except LakeConnectionError as error:
        msg = f"cannot open the lake for bronze Parquet: {error}"
        raise click.ClickException(msg) from error


def _load_partitions(
    loader: BronzeLoader, dataset: Dataset, first: date, last: date
) -> list[LoadResult]:
    results: list[LoadResult] = []
    for partition in sorted(dataset.partitions(first, last), key=_partition_key):
        result = loader.load_partition(partition, dataset.schema_version, dataset.parse)
        print_load_result(result)
        results.append(result)
    return results


def _partition_key(partition: Partition) -> str:
    return partition.key


def main() -> None:
    """Entry point of the ``foz`` console script."""
    try:
        settings = Settings.load()
    except (ValidationError, FozError) as error:
        failure = boundary(error)
        if failure is None:
            raise
        failure.show()
        raise SystemExit(failure.exit_code) from None
    configure_logging(settings.log_level)
    config = RunnerConfig(timezone=zone_of(settings.timezone))
    build_cli(config=config)()
