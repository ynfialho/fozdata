"""The hourly ``pipeline`` cron: the daily pipeline once a day, then the queue.

At ``LUME_JOBS_DAILY_HOUR`` (UTC) the run first does the daily part over the
window from ``LUME_JOBS_LOOKBACK_DAYS`` days ago to yesterday: ``lume ingest``
and ``lume load`` for each ``LUME_JOBS_DAILY`` item, the same for today only for
each ``LUME_JOBS_TODAY`` item (sources that publish a snapshot of the current
day), ``lume load`` for each
``LUME_JOBS_QUEUE`` item, ``lume transform`` once and ``lume snapshot --delta``
for each redistributable dataset. A failed step is recorded and the run goes on.

Every run then advances the queue: day by day from ``LUME_JOBS_QUEUE_SINCE`` to
yesterday, ``lume ingest`` of each queue item, and ``lume load`` of that day
only when the ingest completed it. The queue stops at the first failed or
blocked day, and never starts a day once ``LUME_JOBS_TIME_BUDGET_SECONDS`` have
passed since the run began.

The exit status is 1 if any step failed. Every command writes to the logs.
"""

import os
import subprocess
import sys
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from lume_datasets.registry import load_registry

COMPLETE = '"status": "complete"'
DEFAULT_LOOKBACK_DAYS = 7
DEFAULT_DAILY_HOUR = 9
DEFAULT_BUDGET_SECONDS = 3000
DEFAULT_TIMEZONE = "America/Sao_Paulo"

Run = Callable[[Sequence[str], bool], tuple[int, str]]
Clock = Callable[[], float]
Datasets = Callable[[], list[str]]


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

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> "Config":
        """Read the ``LUME_JOBS_*`` variables and ``LUME_TIMEZONE``."""
        since = environ.get("LUME_JOBS_QUEUE_SINCE", "").strip()
        return cls(
            daily=parse_items(environ.get("LUME_JOBS_DAILY", "")),
            today=parse_items(environ.get("LUME_JOBS_TODAY", "")),
            queue=parse_items(environ.get("LUME_JOBS_QUEUE", "")),
            lookback_days=int(
                environ.get("LUME_JOBS_LOOKBACK_DAYS", DEFAULT_LOOKBACK_DAYS)
            ),
            queue_since=date.fromisoformat(since) if since else None,
            daily_hour=int(environ.get("LUME_JOBS_DAILY_HOUR", DEFAULT_DAILY_HOUR)),
            budget_seconds=float(
                environ.get("LUME_JOBS_TIME_BUDGET_SECONDS", DEFAULT_BUDGET_SECONDS)
            ),
            timezone=ZoneInfo(environ.get("LUME_TIMEZONE", DEFAULT_TIMEZONE)),
        )


def _say(line: str) -> None:
    sys.stdout.write(line + "\n")
    sys.stdout.flush()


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


class Pipeline:
    """One run of the job, over injected commands, clock and dataset list."""

    def __init__(
        self, config: Config, run: Run, clock: Clock, datasets: Datasets
    ) -> None:
        """Remember what the run calls; the budget starts now."""
        self._config = config
        self._run = run
        self._clock = clock
        self._datasets = datasets
        self._started = clock()
        self.failed = False

    def _lume(self, *args: str, capture: bool = False) -> tuple[int, str]:
        code, output = self._run(["lume", *args], capture)
        if code != 0:
            self.failed = True
        return code, output

    def _today(self) -> date:
        return datetime.fromtimestamp(self._clock(), self._config.timezone).date()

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
            self._lume("ingest", item.source, item.dataset, *window)
            self._lume("load", item.source, item.dataset, *window)
        today = ("--since", self._today().isoformat())
        for item in self._config.today:
            self._lume("ingest", item.source, item.dataset, *today)
            self._lume("load", item.source, item.dataset, *today)
        for item in self._config.queue:
            self._lume("load", item.source, item.dataset, *window)
        self._lume("transform")
        names = self._datasets()
        if not names:
            _say("no redistributable dataset; no snapshot written")
        for name in names:
            self._lume("snapshot", name, "--delta")

    def queue(self) -> None:
        """Advance the queue day by day until it fails, blocks or runs out of time."""
        since = self._config.queue_since
        if not self._config.queue:
            return
        if since is None:
            _say("LUME_JOBS_QUEUE_SINCE is not set; queue skipped")
            self.failed = True
            return
        for day in days(since, self._yesterday()):
            if self._clock() - self._started >= self._config.budget_seconds:
                _say(f"time budget spent; queue stops before {day}")
                return
            if not self._queue_day(day.isoformat()):
                return

    def _queue_day(self, day: str) -> bool:
        for item in self._config.queue:
            code, output = self._lume(
                "ingest", item.source, item.dataset, "--since", day, capture=True
            )
            sys.stdout.write(output)
            sys.stdout.flush()
            if code != 0:
                return False
            if COMPLETE in output:
                load, _ = self._lume("load", item.source, item.dataset, "--since", day)
                if load != 0:
                    return False
        return True

    def run(self) -> int:
        """Run the daily part when due, then the queue; return the exit status."""
        if self.is_daily_hour():
            self.daily()
        self.queue()
        return 1 if self.failed else 0


def run_command(args: Sequence[str], capture: bool) -> tuple[int, str]:
    """Run a command; its stderr, and its stdout unless captured, go to the logs."""
    sys.stdout.flush()
    completed = subprocess.run(  # noqa: S603
        list(args),
        check=False,
        stdout=subprocess.PIPE if capture else None,
        text=True,
    )
    return completed.returncode, completed.stdout or ""


def redistributable() -> list[str]:
    """Return the registry datasets that snapshots may include."""
    return [spec.name for spec in load_registry() if spec.redistributable]


def main() -> int:
    """Run the job configured by the environment."""
    config = Config.from_environment(os.environ)
    return Pipeline(config, run_command, time.time, redistributable).run()


if __name__ == "__main__":
    sys.exit(main())
