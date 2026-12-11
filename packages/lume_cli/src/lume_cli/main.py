"""The ``lume`` command line."""

import importlib
import json
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace
from datetime import date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import click
from lume_common.logging import configure_logging
from lume_common.settings import Settings
from lume_common.types import Partition
from lume_ingest.contract import Source
from lume_ingest.manifest import Lake
from lume_ingest.registry import RegistryError, load_sources, ordered_datasets
from lume_ingest.runner import PartitionResult, Runner, RunnerConfig
from lume_lake import LakeClient

SourceLoader = Callable[[], Mapping[str, Source]]
LakeFactory = Callable[[], Lake]
CASSETTE_DIR = Path("tests/cassettes")
CASSETTE_SUFFIX = ".yaml"
DATE_FORMAT = "%Y-%m-%d"
UNHEALTHY = frozenset({"failed", "blocked"})
EXIT_UNHEALTHY = 1


def lake_from_settings() -> Lake:
    """Return the lake configured by LUME_LAKE_* settings."""
    return LakeClient.from_settings(Settings.load())


def print_result(result: PartitionResult) -> None:
    """Print a partition result as one JSON line on stdout."""
    print(json.dumps(result.log_record()), flush=True)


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
        path = root / partition.source / partition.dataset
        cassette = path / f"{partition.key}{CASSETTE_SUFFIX}"
        if not cassette.is_file():
            msg = f"no cassette at {cassette}"
            raise FileNotFoundError(msg)
        return player.use_cassette(str(cassette))

    return play


@dataclass(frozen=True)
class IngestOptions:
    """The options of ``lume ingest``, as click parses them."""

    since: datetime
    until: datetime | None
    force: bool
    cassette: Path | None

    @property
    def first(self) -> date:
        """Return the first day to ingest."""
        return self.since.date()

    @property
    def last(self) -> date:
        """Return the last day to ingest, inclusive."""
        return self.first if self.until is None else self.until.date()


def _sources_epilog(sources: Mapping[str, Source]) -> str:
    if not sources:
        return "No sources are registered."
    lines = [
        f"  {name}: {', '.join(dataset.name for dataset in source.datasets)}"
        for name, source in sorted(sources.items())
    ]
    return "\b\nRegistered sources and their datasets:\n" + "\n".join(lines)


def build_cli(
    load: SourceLoader = load_sources,
    lake_factory: LakeFactory = lake_from_settings,
    config: RunnerConfig | None = None,
) -> click.Group:
    """Build the ``lume`` command group over the registered sources."""
    sources = load()
    base = config or RunnerConfig()

    @click.group()
    def cli() -> None:
        """Lumescope command line."""

    @cli.command(epilog=_sources_epilog(sources))
    @click.argument("source", type=click.Choice(sorted(sources)))
    @click.argument("dataset", required=False)
    @click.option("--since", type=click.DateTime([DATE_FORMAT]), required=True)
    @click.option(
        "--until",
        type=click.DateTime([DATE_FORMAT]),
        help="Last day, inclusive. Defaults to --since.",
    )
    @click.option("--force", is_flag=True, help="Redo partitions already complete.")
    @click.option(
        "--cassette",
        type=click.Path(file_okay=False, path_type=Path),
        is_flag=False,
        flag_value=CASSETTE_DIR,
        default=None,
        help=(
            "Replay HTTP from <DIR>/<source>/<dataset>/<partition>.yaml "
            f"cassettes; DIR defaults to {CASSETTE_DIR}."
        ),
    )
    def ingest(source: str, dataset: str | None, **params: Any) -> None:
        """Write SOURCE partitions to the lake; all datasets unless DATASET."""
        options = IngestOptions(**params)
        chosen = sources[source]
        selected = None if dataset is None else [dataset]
        try:
            ordered_datasets(chosen, selected)
        except RegistryError as error:
            raise click.UsageError(str(error)) from error
        if options.last < options.first:
            msg = "--until must not be before --since"
            raise click.UsageError(msg)
        run_config = replace(base, on_result=print_result)
        if options.cassette is not None:
            run_config = replace(
                run_config,
                around_partition=cassette_player(
                    options.cassette, source_hosts(chosen)
                ),
            )
        runner = Runner(lake_factory(), run_config)
        results = runner.run(
            chosen, selected, options.first, options.last, force=options.force
        )
        if any(result.status in UNHEALTHY for result in results):
            raise SystemExit(EXIT_UNHEALTHY)

    return cli


def main() -> None:
    """Entry point of the ``lume`` console script."""
    configure_logging(Settings.load().log_level)
    build_cli()()
