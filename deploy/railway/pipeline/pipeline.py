"""The hourly ``pipeline`` cron: the daily pipeline once a day, then the queue.

At ``FOZ_JOBS_DAILY_HOUR`` (UTC) the run first does the daily part over the
window from ``FOZ_JOBS_LOOKBACK_DAYS`` days ago to yesterday: ``foz ingest``
and ``foz load`` for each ``FOZ_JOBS_DAILY`` item, the same for today only for
each ``FOZ_JOBS_TODAY`` item (sources that publish a snapshot of the current
day), ``foz load`` for each
``FOZ_JOBS_QUEUE`` item, ``foz transform`` once and ``foz snapshot --delta``
for each redistributable dataset. A failed step is recorded and the run goes on.

With ``FOZ_JOBS_ENGINE=lake`` the daily part loads each item the same way
(``foz load`` also writes the bronze Parquet) and then builds on the lake:
``foz transform --target lake`` once, and for each registry dataset, internal
ones included, ``foz publish`` and ``foz history``, parents before the datasets they are
``pruned_with``, plus ``foz history --backfill`` for the datasets a prune
touches (those with a hot window and those pruned with one), since a backfill
reads the whole Postgres table. A dataset whose publish or history fails skips
the rest of its steps. Then ``foz snapshot --delta`` for each
redistributable dataset, and ``foz prune`` of each dataset with a hot window
once it, and every dataset pruned with it, has published and written history:
a prune needs the history of the children it removes. A failed transform skips
publish, history and prune, and the snapshots still run, as on postgres. With
the default
``postgres`` the chain is the one above, unchanged. Every step logs one line
with its exit status and duration.

Every run then advances the queue: day by day from ``FOZ_JOBS_QUEUE_SINCE`` to
yesterday, ``foz ingest`` and then ``foz load`` of each queue item that has no
marker for that day yet, whether the ingest fetched the day or skipped it as
already complete. A load that succeeds writes the marker
``state/pipeline/queue/<source>/<dataset>/<day>`` to the lake, so the next run
resumes at the first day and item without one. The queue stops at the first
failed or blocked day, and never starts a day once
``FOZ_JOBS_TIME_BUDGET_SECONDS`` have passed since the run began.

When ``FOZ_JOBS_MAX_RECORDS`` is set, every ingest passes ``--max-records``,
so each partition is a sample of at most that many records (for dev). A sample
leaves rows without their parent, so every ``foz transform`` of that run gets
``FOZ_DBT_SAMPLE=true``, which turns the gold ``relationships`` tests into
warnings; no other step sees it, and a value set by hand in the environment is
dropped, so the cap alone decides.

The exit status is 1 if any step failed. Every command writes to the logs.
"""

import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Protocol, get_args
from zoneinfo import ZoneInfo

from foz_common.clock import local_date, zone_of
from foz_common.settings import DEFAULT_JOBS_ENGINE, JobsEngine, Settings
from foz_datasets.registry import DatasetSpec, load_registry
from foz_lake.client import LakeClient

MARKER_PREFIX = "state/pipeline/queue"
SAMPLE_ENVIRONMENT = {"FOZ_DBT_SAMPLE": "true"}
MARKER_BODY = b"loaded"
DEFAULT_LOOKBACK_DAYS = 7
DEFAULT_DAILY_HOUR = 9
DEFAULT_BUDGET_SECONDS = 3000
DEFAULT_TIMEZONE = "America/Sao_Paulo"

Run = Callable[[Sequence[str], Mapping[str, str]], int]
Clock = Callable[[], float]
HOURS_IN_DAY = 24


@dataclass(frozen=True)
class Item:
    """One ``source:dataset`` entry of a job list."""

    source: str
    dataset: str


@dataclass(frozen=True)
class Catalog:
    """The registry datasets the run acts on."""

    redistributable: Callable[[], list[str]]
    published: Callable[[], list[DatasetSpec]]


@dataclass(frozen=True)
class Config:
    """The job lists, window, daily hour and budget, read from the environment."""

    daily: tuple[Item, ...]
    today: tuple[Item, ...]
    queue: tuple[Item, ...]
    lookback_days: int
    queue_since: date | None
    daily_hour: int
    budget_seconds: float
    timezone: ZoneInfo
    max_records: int | None = None
    engine: JobsEngine = DEFAULT_JOBS_ENGINE

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> "Config":
        """Read the ``FOZ_JOBS_*`` variables and ``FOZ_TIMEZONE``."""
        since = environ.get("FOZ_JOBS_QUEUE_SINCE", "").strip()
        lookback = int(environ.get("FOZ_JOBS_LOOKBACK_DAYS", DEFAULT_LOOKBACK_DAYS))
        if lookback < 1:
            msg = f"FOZ_JOBS_LOOKBACK_DAYS must be at least 1, not {lookback}"
            raise ValueError(msg)
        hour = int(environ.get("FOZ_JOBS_DAILY_HOUR", DEFAULT_DAILY_HOUR))
        if not 0 <= hour < HOURS_IN_DAY:
            msg = f"FOZ_JOBS_DAILY_HOUR must be between 0 and 23, not {hour}"
            raise ValueError(msg)
        return cls(
            daily=parse_items(environ.get("FOZ_JOBS_DAILY", "")),
            today=parse_items(environ.get("FOZ_JOBS_TODAY", "")),
            queue=parse_items(environ.get("FOZ_JOBS_QUEUE", "")),
            lookback_days=lookback,
            queue_since=date.fromisoformat(since) if since else None,
            daily_hour=hour,
            budget_seconds=float(
                environ.get("FOZ_JOBS_TIME_BUDGET_SECONDS", DEFAULT_BUDGET_SECONDS)
            ),
            timezone=zone_of(environ.get("FOZ_TIMEZONE", DEFAULT_TIMEZONE)),
            max_records=max_records(environ),
            engine=engine(environ),
        )


def _say(line: str) -> None:
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


def max_records(environ: Mapping[str, str]) -> int | None:
    """Read ``FOZ_JOBS_MAX_RECORDS``: a per-partition sample cap, unset by default."""
    raw = environ.get("FOZ_JOBS_MAX_RECORDS", "").strip()
    if not raw:
        return None
    cap = int(raw)
    if cap < 1:
        msg = f"FOZ_JOBS_MAX_RECORDS must be at least 1, not {cap}"
        raise ValueError(msg)
    return cap


def engine(environ: Mapping[str, str]) -> JobsEngine:
    """Read ``FOZ_JOBS_ENGINE``: ``postgres`` (the default) or ``lake``."""
    raw = environ.get("FOZ_JOBS_ENGINE", "").strip() or DEFAULT_JOBS_ENGINE
    for choice in get_args(JobsEngine):
        if raw == choice:
            return choice
    choices = " or ".join(get_args(JobsEngine))
    msg = f"FOZ_JOBS_ENGINE must be {choices}, not {raw!r}"
    raise ValueError(msg)


def parse_items(text: str) -> tuple[Item, ...]:
    """Return the ``source:dataset`` items of a space-separated list."""
    items: list[Item] = []
    for word in text.split():
        source, separator, dataset = word.partition(":")
        if not separator or not source or not dataset:
            msg = f"expected source:dataset, got {word!r}"
            raise ValueError(msg)
        items.append(Item(source, dataset))
    return tuple(items)


def days(first: date, last: date) -> Iterator[date]:
    """Yield every day from ``first`` to ``last``, inclusive."""
    day = first
    while day <= last:
        yield day
        day += timedelta(days=1)


class Markers(Protocol):
    """Which queue days are loaded, per item."""

    def loaded(self, item: Item) -> set[str]:
        """Return the days already loaded for item."""
        ...

    def mark(self, item: Item, day: str) -> None:
        """Record that day is loaded for item."""
        ...


class LakeMarkers:
    """Markers kept in the lake, one small object per item and day."""

    def __init__(self, lake: Callable[[], LakeClient]) -> None:
        """Build the lake client only when a marker is first needed."""
        self._factory = lake
        self._lake: LakeClient | None = None

    def _client(self) -> LakeClient:
        if self._lake is None:
            self._lake = self._factory()
        return self._lake

    @staticmethod
    def _prefix(item: Item) -> str:
        return f"{MARKER_PREFIX}/{item.source}/{item.dataset}/"

    def loaded(self, item: Item) -> set[str]:
        """Return the days that have a marker under the item's prefix."""
        prefix = self._prefix(item)
        return {key.removeprefix(prefix) for key in self._client().list(prefix)}

    def mark(self, item: Item, day: str) -> None:
        """Write the marker; an identical marker already there counts as written."""
        self._client().put_bytes(self._prefix(item) + day, MARKER_BODY)


class Pipeline:
    """One run of the job, over injected commands, clock and datasets."""

    def __init__(
        self,
        config: Config,
        run: Run,
        clock: Clock,
        catalog: Catalog,
        markers: Markers,
    ) -> None:
        """Remember what the run calls; the budget starts now."""
        self._config = config
        self._run = run
        self._clock = clock
        self._catalog = catalog
        self._markers = markers
        self._started = clock()
        self.failed = False

    def _foz(self, *args: str, environment: Mapping[str, str] | None = None) -> int:
        began = self._clock()
        code = self._run(["foz", *args], environment or {})
        took = self._clock() - began
        _say(f"step foz {' '.join(args)}: exit {code} in {took:.1f}s")
        if code != 0:
            self.failed = True
        return code

    def _load(self, *args: str) -> int:
        parquet = ("--parquet",) if self._config.engine == "lake" else ()
        return self._foz("load", *args, *parquet)

    def _transform(self, *args: str) -> int:
        sampled = self._config.max_records is not None
        environment = SAMPLE_ENVIRONMENT if sampled else None
        return self._foz("transform", *args, environment=environment)

    def _ingest(self, *args: str) -> int:
        cap = self._config.max_records
        sample = () if cap is None else ("--max-records", str(cap))
        return self._foz("ingest", *args, *sample)

    def _today(self) -> date:
        return local_date(
            datetime.fromtimestamp(self._clock(), UTC), self._config.timezone
        )

    def _yesterday(self) -> date:
        return self._today() - timedelta(days=1)

    def is_daily_hour(self) -> bool:
        """Return whether this run is the one that does the daily part."""
        hour = datetime.fromtimestamp(self._started, UTC).hour
        return hour == self._config.daily_hour

    def daily(self) -> None:
        """Ingest, load, transform and snapshot, recording every failure."""
        until = self._yesterday()
        since = (until - timedelta(days=self._config.lookback_days - 1)).isoformat()
        window = ("--since", since, "--until", until.isoformat())
        for item in self._config.daily:
            self._ingest(item.source, item.dataset, *window)
            self._load(item.source, item.dataset, *window)
        today = ("--since", self._today().isoformat())
        for item in self._config.today:
            self._ingest(item.source, item.dataset, *today)
            self._load(item.source, item.dataset, *today)
        for item in self._config.queue:
            self._load(item.source, item.dataset, *window)
        if self._config.engine == "lake":
            self._lake_chain()
        else:
            self._transform()
            self._snapshots()

    def _snapshots(self) -> None:
        names = self._catalog.redistributable()
        if not names:
            _say("no redistributable dataset; no snapshot written")
        for name in names:
            self._foz("snapshot", name, "--delta")

    @staticmethod
    def _prunable(spec: DatasetSpec) -> bool:
        return spec.hot_window is not None or spec.pruned_with is not None

    def _lake_chain(self) -> None:
        if self._transform("--target", "lake") != 0:
            _say("transform failed; publish, history and prune skipped")
            self._snapshots()
            return
        specs = sorted(
            self._catalog.published(), key=lambda spec: spec.pruned_with is not None
        )
        done: set[str] = set()
        for spec in specs:
            if self._foz("publish", spec.name) != 0:
                _say(f"{spec.name}: publish failed; history and prune skipped")
            elif self._foz("history", spec.name) != 0:
                _say(f"{spec.name}: history failed; prune skipped")
            elif self._prunable(spec) and (
                self._foz("history", spec.name, "--backfill") != 0
            ):
                _say(f"{spec.name}: history backfill failed; prune skipped")
            else:
                done.add(spec.name)
        self._snapshots()
        for spec in specs:
            if spec.hot_window is None:
                continue
            family = {spec.name} | {
                child.name
                for child in specs
                if child.pruned_with is not None
                and child.pruned_with.dataset == spec.name
            }
            if family <= done:
                self._foz("prune", spec.name)
            else:
                _say(f"{spec.name}: not published with its children; prune skipped")

    def queue(self) -> None:
        """Advance the queue day by day until it fails, blocks or runs out of time."""
        since = self._config.queue_since
        if not self._config.queue:
            return
        if since is None:
            _say("FOZ_JOBS_QUEUE_SINCE is not set; queue skipped")
            self.failed = True
            return
        loaded: dict[Item, set[str]] | None = None
        for day in days(since, self._yesterday()):
            if self._clock() - self._started >= self._config.budget_seconds:
                _say(f"time budget spent; queue stops before {day}")
                return
            if loaded is None:
                loaded = {
                    item: self._markers.loaded(item) for item in self._config.queue
                }
            name = day.isoformat()
            pending = [item for item in self._config.queue if name not in loaded[item]]
            if pending and not self._queue_day(name, pending):
                return

    def _queue_day(self, day: str, items: Sequence[Item]) -> bool:
        for item in items:
            window = (item.source, item.dataset, "--since", day)
            if self._ingest(*window) != 0:
                return False
            if self._load(*window) != 0:
                return False
            self._markers.mark(item, day)
        return True

    def run(self) -> int:
        """Run the daily part when due, then the queue; return the exit status."""
        if self.is_daily_hour():
            self.daily()
        self.queue()
        return 1 if self.failed else 0


def run_command(args: Sequence[str], environment: Mapping[str, str]) -> int:
    """Run a command with its output going to the logs; return its exit status."""
    sys.stdout.flush()
    inherited = {k: v for k, v in os.environ.items() if k not in SAMPLE_ENVIRONMENT}
    return subprocess.run(  # noqa: S603
        list(args), env={**inherited, **environment}, check=False
    ).returncode


def redistributable() -> list[str]:
    """Return the registry datasets that snapshots may include."""
    return [spec.name for spec in load_registry() if spec.redistributable]


def published() -> list[DatasetSpec]:
    """Return every registry dataset, internal ones included."""
    return list(load_registry().with_internal())


def main() -> int:
    """Run the job configured by the environment."""
    config = Config.from_environment(os.environ)
    markers = LakeMarkers(lambda: LakeClient.from_settings(Settings.load()))
    catalog = Catalog(redistributable, published)
    return Pipeline(config, run_command, time.time, catalog, markers).run()


if __name__ == "__main__":
    sys.exit(main())
