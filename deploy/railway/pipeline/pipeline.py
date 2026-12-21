"""The hourly ``pipeline`` cron: the daily pipeline once a day, then the queue.

At ``FOZ_JOBS_DAILY_HOUR`` (UTC) the run first does the daily part over the
window from ``FOZ_JOBS_LOOKBACK_DAYS`` days ago to yesterday: ``foz ingest``
and ``foz load`` for each ``FOZ_JOBS_DAILY`` item, the same for today only for
each ``FOZ_JOBS_TODAY`` item (sources that publish a snapshot of the current
day), ``foz load`` for each
``FOZ_JOBS_QUEUE`` item, ``foz transform`` once and ``foz snapshot --delta``
for each redistributable dataset. A failed step is recorded and the run goes on.

Every run then advances the queue: day by day from ``FOZ_JOBS_QUEUE_SINCE`` to
yesterday, ``foz ingest`` and then ``foz load`` of each queue item that has no
marker for that day yet, whether the ingest fetched the day or skipped it as
already complete. A load that succeeds writes the marker
``state/pipeline/queue/<source>/<dataset>/<day>`` to the lake, so the next run
resumes at the first day and item without one. The queue stops at the first
failed or blocked day, and never starts a day once
``FOZ_JOBS_TIME_BUDGET_SECONDS`` have passed since the run began.

When ``FOZ_JOBS_MAX_RECORDS`` is set, every ingest passes ``--max-records``,
so each partition is a sample of at most that many records (for dev).

The exit status is 1 if any step failed. Every command writes to the logs.
"""

import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Protocol
from zoneinfo import ZoneInfo

from foz_common.clock import local_date, zone_of
from foz_common.settings import Settings
from foz_datasets.registry import load_registry
from foz_lake.client import LakeClient

MARKER_PREFIX = "state/pipeline/queue"
MARKER_BODY = b"loaded"
DEFAULT_LOOKBACK_DAYS = 7
DEFAULT_DAILY_HOUR = 9
DEFAULT_BUDGET_SECONDS = 3000
DEFAULT_TIMEZONE = "America/Sao_Paulo"

Run = Callable[[Sequence[str]], int]
Clock = Callable[[], float]
Datasets = Callable[[], list[str]]
HOURS_IN_DAY = 24


@dataclass(frozen=True)
class Item:
    """One ``source:dataset`` entry of a job list."""

    source: str
    dataset: str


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
    """One run of the job, over injected commands, clock and dataset list."""

    def __init__(
        self,
        config: Config,
        run: Run,
        clock: Clock,
        datasets: Datasets,
        markers: Markers,
    ) -> None:
        """Remember what the run calls; the budget starts now."""
        self._config = config
        self._run = run
        self._clock = clock
        self._datasets = datasets
        self._markers = markers
        self._started = clock()
        self.failed = False

    def _foz(self, *args: str) -> int:
        code = self._run(["foz", *args])
        if code != 0:
            self.failed = True
        return code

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
            self._foz("load", item.source, item.dataset, *window)
        today = ("--since", self._today().isoformat())
        for item in self._config.today:
            self._ingest(item.source, item.dataset, *today)
            self._foz("load", item.source, item.dataset, *today)
        for item in self._config.queue:
            self._foz("load", item.source, item.dataset, *window)
        self._foz("transform")
        names = self._datasets()
        if not names:
            _say("no redistributable dataset; no snapshot written")
        for name in names:
            self._foz("snapshot", name, "--delta")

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
            if self._foz("load", *window) != 0:
                return False
            self._markers.mark(item, day)
        return True

    def run(self) -> int:
        """Run the daily part when due, then the queue; return the exit status."""
        if self.is_daily_hour():
            self.daily()
        self.queue()
        return 1 if self.failed else 0


def run_command(args: Sequence[str]) -> int:
    """Run a command with its output going to the logs; return its exit status."""
    sys.stdout.flush()
    return subprocess.run(list(args), check=False).returncode  # noqa: S603


def redistributable() -> list[str]:
    """Return the registry datasets that snapshots may include."""
    return [spec.name for spec in load_registry() if spec.redistributable]


def main() -> int:
    """Run the job configured by the environment."""
    config = Config.from_environment(os.environ)
    markers = LakeMarkers(lambda: LakeClient.from_settings(Settings.load()))
    return Pipeline(config, run_command, time.time, redistributable, markers).run()


if __name__ == "__main__":
    sys.exit(main())
