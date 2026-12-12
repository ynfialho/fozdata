"""The options of ``lume ingest`` and the clock they set, shared with verify.

"Today" is the system date in the source's timezone (else LUME_TIMEZONE)
unless ``--today`` fixes it. With ``--cassette`` and no ``--today``, it is the
day the replayed cassettes were recorded on: every cassette carries a
top-level ``recorded_on`` date, and the cassettes of the partitions a dataset
run covers must agree on it. The partition key alone cannot stand for it,
because sources read the same key differently: a daily snapshot can be
fetched only on its own day, a closed day only after it ends. The recording
day is the fact both rules need. A range with no cassette keeps the system
date, since nothing in it can be replayed anyway.

In cassette mode, a lookback partition without a cassette is reported as
skipped instead of failing: the window moves with the clock, and only the
requested range is expected to have been recorded.
"""

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import date, datetime
from functools import partial
from pathlib import Path
from typing import cast

import click
import yaml
from lume_common.types import Partition
from lume_ingest.contract import Dataset, Source
from lume_ingest.runner import RunnerConfig, TodayFor, wall_today

CASSETTE_DIR = Path("tests") / "cassettes"
CASSETTE_SUFFIX = ".yaml"
RECORDED_ON = "recorded_on"


def default_cassette_dir(start: Path) -> Path:
    """Return ``tests/cassettes`` of the nearest ancestor of start that has one.

    Raises click.UsageError when no ancestor has it, so ``--cassette`` works
    from any folder of the workspace and asks for ``--cassette-dir`` elsewhere.
    """
    for folder in (start, *start.parents):
        candidate = folder / CASSETTE_DIR
        if candidate.is_dir():
            return candidate
    msg = f"no {CASSETTE_DIR} above {start}; pass --cassette-dir"
    raise click.UsageError(msg)


def cassette_path(root: Path, partition: Partition) -> Path:
    """Return ``<root>/<source>/<dataset>/<key>.yaml``, the partition's cassette."""
    folder = root / partition.source / partition.dataset
    return folder / f"{partition.key}{CASSETTE_SUFFIX}"


def recorded_on(cassette: Path) -> date:
    """Return the ``recorded_on`` day of a cassette, or raise click.UsageError."""
    document: object = yaml.safe_load(cassette.read_text(encoding="utf-8"))
    value: object = None
    if isinstance(document, dict):
        value = cast("dict[str, object]", document).get(RECORDED_ON)
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError:
            pass
    msg = (
        f"{cassette} has no valid top-level {RECORDED_ON} (YYYY-MM-DD); "
        "add the day it was recorded or pass --today"
    )
    raise click.UsageError(msg)


def cassette_today(root: Path, fallback: Callable[[Source], date]) -> TodayFor:
    """Return a clock reading ``recorded_on`` from the cassettes of each range.

    Every cassette of the range must carry the same day, since one run has
    one today; mixed days are a usage error (replay them one at a time).
    """

    def today(source: Source, dataset: Dataset, since: date, until: date) -> date:
        days = {
            path: recorded_on(path)
            for partition in dataset.partitions(since, until)
            if (path := cassette_path(root, partition)).is_file()
        }
        if not days:
            return fallback(source)
        distinct = sorted(set(days.values()))
        if len(distinct) > 1:
            listed = ", ".join(f"{path.name}={day}" for path, day in days.items())
            msg = (
                f"cassettes of {source.name}.{dataset.name} {since}..{until} have "
                f"different {RECORDED_ON} ({listed}); replay one day at a time "
                "or pass --today"
            )
            raise click.UsageError(msg)
        return distinct[0]

    return today


def fixed_clock(day: date) -> TodayFor:
    """Return a clock that always says ``day``."""

    def today(source: Source, dataset: Dataset, since: date, until: date) -> date:
        return day

    return today


def has_cassette(root: Path) -> Callable[[Partition], bool]:
    """Return whether a partition has a cassette under ``root``."""

    def check(partition: Partition) -> bool:
        return cassette_path(root, partition).is_file()

    return check


def clocked(
    base: RunnerConfig, today: date | None, cassette_root: Path | None
) -> RunnerConfig:
    """Return ``base`` with the clock and replay check the options ask for."""
    if cassette_root is None:
        return base if today is None else replace(base, today=fixed_clock(today))
    clock = (
        fixed_clock(today)
        if today is not None
        else cassette_today(cassette_root, partial(wall_today, base))
    )
    return replace(base, today=clock, replayable=has_cassette(cassette_root))


@dataclass(frozen=True)
class IngestOptions:
    """The options of ``lume ingest``, as click parses them."""

    since: datetime | None
    until: datetime | None
    force: bool
    cassette: bool
    cassette_dir: Path | None
    today: datetime | None = None
    max_records: int | None = None

    def __post_init__(self) -> None:
        """Require at least one end of the range."""
        if self.since is None and self.until is None:
            msg = "pass --since, --until or both"
            raise click.UsageError(msg)

    @property
    def first(self) -> date:
        """Return the first day to ingest; defaults to --until."""
        chosen = self.since or self.until
        if chosen is None:
            msg = "pass --since, --until or both"
            raise click.UsageError(msg)
        return chosen.date()

    @property
    def last(self) -> date:
        """Return the last day to ingest, inclusive; defaults to --since."""
        return self.first if self.until is None else self.until.date()

    @property
    def fixed_today(self) -> date | None:
        """Return the day --today fixes, if any."""
        return None if self.today is None else self.today.date()

    def cassette_root(self) -> Path | None:
        """Return the cassette folder to replay, or None without --cassette."""
        if not self.cassette:
            return None
        return self.cassette_dir or default_cassette_dir(Path.cwd())

    def runner_config(self, base: RunnerConfig) -> RunnerConfig:
        """Return ``base`` with the clock and record cap these options set."""
        config = clocked(base, self.fixed_today, self.cassette_root())
        if self.max_records is None:
            return config
        return replace(config, max_records=self.max_records)
