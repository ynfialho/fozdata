"""The clock of ``lume ingest``: --today, cassette recorded_on and lookback."""

import json
from collections.abc import Iterable
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import click
import pytest
from click.testing import CliRunner, Result
from fake_source import FakeSource, RowsDataset
from fake_source.clock import FakeClock
from fake_source.lake import PrefixedLake
from lume_cli.ingest_options import (
    IngestOptions,
    cassette_today,
    clocked,
    recorded_on,
)
from lume_cli.main import build_cli
from lume_common.types import Partition
from lume_ingest.contract import Source
from lume_ingest.registry import Registry
from lume_ingest.runner import NOT_REPLAYABLE, Runner, RunnerConfig
from lume_source_cgu_sanctions import source as cgu_source
from lume_source_pncp import source as pncp_source

EXIT_USAGE = 2
RECORDED = date(2026, 12, 11)
EMPTY_CASSETTE = "recorded_on: {day}\ninteractions: []\nversion: 1\n"


@dataclass
class SnapshotRows(RowsDataset):
    """Rows whose only partition is the clock's day, like a daily snapshot."""

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        if today is None:
            return super().partitions(since, until)
        if not since <= today <= until:
            return []
        return [Partition(self.source, self.name, today.isoformat())]


def config_of(clock: FakeClock) -> RunnerConfig:
    return RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )


def invoke(
    lake: PrefixedLake, clock: FakeClock, sources: dict[str, Source], args: list[str]
) -> Result:
    cli = build_cli(
        load=lambda: Registry(sources=sources),
        lake_factory=lambda: lake,
        config=config_of(clock),
    )
    return CliRunner().invoke(cli, args)


def lines(result: Result) -> list[dict[str, Any]]:
    return [json.loads(line) for line in result.stdout.splitlines() if line]


def cassette(root: Path, partition: Partition, text: str) -> Path:
    folder = root / partition.source / partition.dataset
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{partition.key}.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_lookback_dataset_replays_with_cassette(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    dataset = RowsDataset("rows", lookback_days=2)
    sources: dict[str, Source] = {"fake": FakeSource("fake", (dataset,))}
    day = Partition("fake", "rows", "2026-12-10")
    cassette(tmp_path, day, EMPTY_CASSETTE.format(day=RECORDED))
    args = ["ingest", "fake", "rows", "--since", day.key, "--cassette"]
    result = invoke(lake, clock, sources, [*args, "--cassette-dir", str(tmp_path)])
    assert result.exit_code == 0, result.output
    outcome = {line["partition"]: line["status"] for line in lines(result)}
    assert outcome == {"2026-12-09": "skipped", "2026-12-10": "complete"}
    skipped = next(line for line in lines(result) if line["status"] == "skipped")
    assert skipped["note"] == NOT_REPLAYABLE
    assert dataset.fetched == ["2026-12-10"]


def test_cassette_clock_picks_the_snapshot_day(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    sources: dict[str, Source] = {"fake": FakeSource("fake", (SnapshotRows("rows"),))}
    day = Partition("fake", "rows", "2026-11-20")
    cassette(tmp_path, day, EMPTY_CASSETTE.format(day=day.key))
    args = ["ingest", "fake", "rows", "--until", day.key, "--cassette"]
    result = invoke(lake, clock, sources, [*args, "--cassette-dir", str(tmp_path)])
    assert result.exit_code == 0, result.output
    assert [(line["partition"], line["status"]) for line in lines(result)] == [
        (day.key, "complete")
    ]


def test_today_flag_fixes_the_clock(lake: PrefixedLake, clock: FakeClock) -> None:
    sources: dict[str, Source] = {"fake": FakeSource("fake", (SnapshotRows("rows"),))}
    args = ["ingest", "fake", "--since", "2026-11-01", "--until", "2026-11-30"]
    result = invoke(lake, clock, sources, [*args, "--today", "2026-11-15"])
    assert result.exit_code == 0, result.output
    assert [line["partition"] for line in lines(result)] == ["2026-11-15"]


def test_cassette_without_recorded_on_is_a_usage_error(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    sources: dict[str, Source] = {"fake": FakeSource("fake", (RowsDataset("rows"),))}
    day = Partition("fake", "rows", "2026-11-20")
    path = cassette(tmp_path, day, "interactions: []\nversion: 1\n")
    args = ["ingest", "fake", "--since", day.key, "--cassette"]
    result = invoke(lake, clock, sources, [*args, "--cassette-dir", str(tmp_path)])
    assert result.exit_code == EXIT_USAGE
    assert f"{path} has no valid top-level recorded_on" in result.output


def test_past_until_writes_no_cgu_snapshot(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    sources: dict[str, Source] = {"cgu_sanctions": cgu_source}
    args = ["ingest", "cgu_sanctions", "ceis", "--until", "2026-12-01"]
    result = invoke(lake, clock, sources, args)
    assert result.exit_code == 0, result.output
    assert lines(result) == [
        {
            "source": "cgu_sanctions",
            "dataset": "ceis",
            "status": "no_partitions",
            "note": "no partition of 2026-12-01..2026-12-01 can be fetched on "
            "2026-12-10",
        }
    ]
    assert lake.list("raw/") == []


def test_since_or_until_is_required(lake: PrefixedLake, clock: FakeClock) -> None:
    sources: dict[str, Source] = {"fake": FakeSource("fake", (RowsDataset("rows"),))}
    result = invoke(lake, clock, sources, ["ingest", "fake"])
    assert result.exit_code == EXIT_USAGE
    assert "pass --since, --until or both" in result.output


def test_since_defaults_to_until() -> None:
    options = IngestOptions(None, datetime(2026, 12, 3), False, False, None)
    assert (options.first, options.last) == (date(2026, 12, 3), date(2026, 12, 3))
    assert options.fixed_today is None
    assert options.cassette_root() is None


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2026-12-10", date(2026, 12, 10)),
        ("'2026-12-10'", date(2026, 12, 10)),
        ("2026-12-10T08:30:00", date(2026, 12, 10)),
    ],
)
def test_recorded_on_reads_dates_strings_and_timestamps(
    tmp_path: Path, value: str, expected: date
) -> None:
    path = tmp_path / "c.yaml"
    path.write_text(f"recorded_on: {value}\ninteractions: []\n", encoding="utf-8")
    assert recorded_on(path) == expected


@pytest.mark.parametrize("text", ["recorded_on: soon\n", "- a list\n", ""])
def test_recorded_on_rejects_anything_else(tmp_path: Path, text: str) -> None:
    path = tmp_path / "c.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(click.UsageError, match="recorded_on"):
        recorded_on(path)


def test_cassette_clock_needs_one_recording_day(tmp_path: Path) -> None:
    dataset = RowsDataset("rows")
    source = FakeSource("fake", (dataset,))
    for key in ("2026-12-01", "2026-12-02"):
        cassette(tmp_path, Partition("fake", "rows", key), "recorded_on: 2026-12-04\n")
    clock = cassette_today(tmp_path, lambda _: date(2000, 1, 1))
    first, second, third = (date(2026, 12, n) for n in (1, 2, 3))
    assert clock(source, dataset, first, third) == date(2026, 12, 4)
    assert clock(source, dataset, date(2026, 12, 5), date(2026, 12, 6)) == date(
        2000, 1, 1
    )
    cassette(
        tmp_path, Partition("fake", "rows", "2026-12-03"), "recorded_on: 2026-12-05\n"
    )
    with pytest.raises(click.UsageError, match="different recorded_on"):
        clock(source, dataset, first, third)
    assert clock(source, dataset, second, second) == date(2026, 12, 4)


def test_mixed_recordings_stop_the_ingest_before_any_write(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    sources: dict[str, Source] = {"fake": FakeSource("fake", (RowsDataset("rows"),))}
    for key, day in (("2026-12-01", "2026-12-02"), ("2026-12-02", "2026-12-03")):
        cassette(
            tmp_path, Partition("fake", "rows", key), EMPTY_CASSETTE.format(day=day)
        )
    args = ["ingest", "fake", "--since", "2026-12-01", "--until", "2026-12-02"]
    result = invoke(
        lake, clock, sources, [*args, "--cassette", "--cassette-dir", str(tmp_path)]
    )
    assert result.exit_code == EXIT_USAGE
    assert "different recorded_on" in result.output
    assert lake.list("raw/") == []


def test_clocked_without_options_keeps_the_config() -> None:
    base = RunnerConfig()
    assert clocked(base, None, None) is base


def test_today_flag_wins_over_cassettes(tmp_path: Path) -> None:
    dataset = RowsDataset("rows")
    source = FakeSource("fake", (dataset,))
    config = clocked(RunnerConfig(), date(2026, 1, 2), tmp_path)
    assert config.today is not None
    assert config.today(source, dataset, date(2026, 1, 1), date(2026, 1, 1)) == date(
        2026, 1, 2
    )
    assert not config.replayable(Partition("fake", "rows", "2026-01-01"))


def test_verify_audits_the_partitions_of_the_ingest_clock(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    sources: dict[str, Source] = {"fake": FakeSource("fake", (SnapshotRows("rows"),))}
    features = tmp_path / "map.yaml"
    features.write_text(
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: lume ingest fake rows --since 2026-11-01 --until 2026-11-30"
        " --today 2026-11-15\n"
        "  expect: {min_records: 3, unique: [id]}\n",
        encoding="utf-8",
    )
    report = tmp_path / "report"
    args = ["verify", "--features", str(features), "--report-dir", str(report)]
    result = invoke(lake, clock, sources, args)
    assert result.exit_code == 0, result.output
    items = json.loads((report / "report.json").read_text())["items"]
    assert [item["status"] for item in items] == ["pass"]


def test_source_timezone_decides_today_whatever_lume_timezone(
    lake: PrefixedLake,
) -> None:
    late_evening_in_brasilia = FakeClock(datetime(2026, 12, 11, 1, 0, tzinfo=UTC))
    config = replace(config_of(late_evening_in_brasilia), timezone=UTC)
    runner = Runner(lake, config)
    procurements = pncp_source.datasets[0]
    span = (date(2026, 12, 1), date(2026, 12, 20))
    today = runner.today(pncp_source, procurements, *span)
    assert today == date(2026, 12, 10)
    keys = [p.key for p in procurements.partitions(*span, today)]
    assert keys[-1] == "2026-12-09"
    fake = FakeSource("fake", (RowsDataset("rows"),))
    assert runner.today(fake, fake.datasets[0], *span) == date(2026, 12, 11)
