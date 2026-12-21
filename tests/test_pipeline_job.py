"""deploy/railway/pipeline/pipeline.py with a fake ``foz`` and a fake clock."""

import importlib.util
import os
import stat
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "deploy" / "railway" / "pipeline" / "pipeline.py"
DAILY_HOUR = 9
BUDGET = 3000.0
DAY_SECONDS = 1000.0
ENVIRONMENT = {
    "FOZ_JOBS_DAILY": "acme:readings acme:stations",
    "FOZ_JOBS_TODAY": "acme:alerts",
    "FOZ_JOBS_QUEUE": "acme:items acme:results",
    "FOZ_JOBS_QUEUE_SINCE": "2026-12-08",
    "FOZ_JOBS_LOOKBACK_DAYS": "7",
    "FOZ_JOBS_DAILY_HOUR": str(DAILY_HOUR),
    "FOZ_JOBS_TIME_BUDGET_SECONDS": str(BUDGET),
    "FOZ_TIMEZONE": "America/Sao_Paulo",
}
UNLIMITED = {"FOZ_JOBS_TIME_BUDGET_SECONDS": "1e9"}


def load_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("railway_pipeline", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


job = load_module()


def at(hour: int) -> float:
    return datetime(2026, 12, 11, hour, 0, tzinfo=UTC).timestamp()


class FakeFoz:
    def __init__(self, start: float, failing: frozenset[str] = frozenset()) -> None:
        self.now = start
        self.calls: list[str] = []
        self.failing = failing

    def clock(self) -> float:
        return self.now

    def run(self, args: Sequence[str]) -> int:
        call = " ".join(args[1:])
        self.calls.append(call)
        if args[1] == "ingest" and "--until" not in args:
            self.now += DAY_SECONDS
        return 1 if any(call.startswith(prefix) for prefix in self.failing) else 0


class FakeMarkers:
    def __init__(self, marked: dict[str, set[str]] | None = None) -> None:
        self.marked = marked or {}
        self.reads = 0

    def loaded(self, item: Any) -> set[str]:
        self.reads += 1
        return set(self.marked.get(item.dataset, set()))

    def mark(self, item: Any, day: str) -> None:
        self.marked.setdefault(item.dataset, set()).add(day)


class FakeLake:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {"raw/acme/items/x": b""}

    def list(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))

    def put_bytes(self, key: str, data: bytes) -> None:
        self.objects[key] = data


def make(
    fake: FakeFoz,
    datasets: Sequence[str] = (),
    environment: dict[str, str] | None = None,
    markers: FakeMarkers | None = None,
) -> Any:
    config = job.Config.from_environment({**ENVIRONMENT, **(environment or {})})
    return job.Pipeline(
        config,
        fake.run,
        fake.clock,
        lambda: list(datasets),
        markers if markers is not None else FakeMarkers(),
    )


def run(pipeline: Any) -> int:
    code: int = pipeline.run()
    return code


def test_other_hours_skip_the_daily_part() -> None:
    fake = FakeFoz(at(DAILY_HOUR + 1))
    assert run(make(fake)) == 0
    assert not [call for call in fake.calls if "--until" in call]
    assert "transform" not in fake.calls
    assert fake.calls[0] == "ingest acme items --since 2026-12-08"


def test_daily_hour_runs_the_daily_part_then_the_queue() -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    assert run(make(fake, datasets=["readings"])) == 0
    window = "--since 2026-12-04 --until 2026-12-10"
    daily = [
        f"ingest acme readings {window}",
        f"load acme readings {window}",
        f"ingest acme stations {window}",
        f"load acme stations {window}",
        "ingest acme alerts --since 2026-12-11",
        "load acme alerts --since 2026-12-11",
        f"load acme items {window}",
        f"load acme results {window}",
        "transform",
        "snapshot readings --delta",
    ]
    assert fake.calls[: len(daily)] == daily
    assert fake.calls[len(daily) :][:4] == [
        "ingest acme items --since 2026-12-08",
        "load acme items --since 2026-12-08",
        "ingest acme results --since 2026-12-08",
        "load acme results --since 2026-12-08",
    ]


def test_the_daily_part_counts_days_in_the_local_timezone() -> None:
    fake = FakeFoz(at(1))
    assert run(make(fake, environment={"FOZ_JOBS_DAILY_HOUR": "1"})) == 0
    assert "ingest acme readings --since 2026-12-03 --until 2026-12-09" in fake.calls
    assert "ingest acme alerts --since 2026-12-10" in fake.calls


def test_record_cap_is_passed_to_every_ingest() -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    environment = {"FOZ_JOBS_MAX_RECORDS": "500", **UNLIMITED}
    assert run(make(fake, environment=environment)) == 0
    ingests = [call for call in fake.calls if call.startswith("ingest")]
    assert ingests
    assert all(call.endswith("--max-records 500") for call in ingests)
    loads = [call for call in fake.calls if call.startswith("load")]
    assert not [call for call in loads if "--max-records" in call]


def test_no_record_cap_by_default() -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    assert run(make(fake)) == 0
    assert not [call for call in fake.calls if "--max-records" in call]


def test_failed_daily_step_still_transforms_and_exits_1() -> None:
    fake = FakeFoz(at(DAILY_HOUR), failing=frozenset({"ingest acme readings --"}))
    assert run(make(fake)) == 1
    assert "transform" in fake.calls
    assert any(call.startswith("ingest acme stations") for call in fake.calls)


def test_no_redistributable_dataset_writes_no_snapshot(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    assert run(make(fake)) == 0
    assert not [call for call in fake.calls if call.startswith("snapshot")]
    assert "no redistributable dataset" in capsys.readouterr().out


def test_budget_stops_before_a_new_day(capsys: pytest.CaptureFixture[str]) -> None:
    fake = FakeFoz(at(DAILY_HOUR + 1))
    assert run(make(fake)) == 0
    started = [call for call in fake.calls if call.startswith("ingest acme items")]
    assert started == [
        "ingest acme items --since 2026-12-08",
        "ingest acme items --since 2026-12-09",
    ]
    assert "ingest acme results --since 2026-12-09" in fake.calls
    assert "queue stops before 2026-12-10" in capsys.readouterr().out


def test_failed_day_stops_the_queue_and_exits_1() -> None:
    fake = FakeFoz(
        at(DAILY_HOUR + 1),
        failing=frozenset({"ingest acme results --since 2026-12-08"}),
    )
    assert run(make(fake, environment={"FOZ_JOBS_TIME_BUDGET_SECONDS": "1e9"})) == 1
    assert fake.calls[-1] == "ingest acme results --since 2026-12-08"
    assert "load acme results --since 2026-12-08" not in fake.calls
    assert "ingest acme items --since 2026-12-09" not in fake.calls


def test_loaded_day_is_marked_and_not_run_again() -> None:
    markers = FakeMarkers()
    assert (
        run(make(FakeFoz(at(DAILY_HOUR + 1)), environment=UNLIMITED, markers=markers))
        == 0
    )
    days = {"2026-12-08", "2026-12-09", "2026-12-10"}
    assert markers.marked == {"items": days, "results": days}
    again = FakeFoz(at(DAILY_HOUR + 2))
    assert run(make(again, environment=UNLIMITED, markers=markers)) == 0
    assert again.calls == []


def test_queue_resumes_at_the_first_unmarked_item() -> None:
    markers = FakeMarkers(
        {"items": {"2026-12-08", "2026-12-09"}, "results": {"2026-12-08"}}
    )
    fake = FakeFoz(at(DAILY_HOUR + 1))
    assert run(make(fake, environment=UNLIMITED, markers=markers)) == 0
    assert fake.calls[:2] == [
        "ingest acme results --since 2026-12-09",
        "load acme results --since 2026-12-09",
    ]
    assert markers.reads == len(markers.marked)


def test_failed_load_leaves_no_marker_and_stops_the_queue() -> None:
    markers = FakeMarkers()
    fake = FakeFoz(
        at(DAILY_HOUR + 1), failing=frozenset({"load acme items --since 2026-12-08"})
    )
    assert run(make(fake, environment=UNLIMITED, markers=markers)) == 1
    assert fake.calls[-1] == "load acme items --since 2026-12-08"
    assert markers.marked == {}


def test_lake_markers_list_and_write_under_their_prefix() -> None:
    lake = FakeLake()
    markers = job.LakeMarkers(lambda: lake)
    item = job.Item("acme", "items")
    assert markers.loaded(item) == set()
    markers.mark(item, "2026-12-08")
    assert lake.objects["state/pipeline/queue/acme/items/2026-12-08"] == b"loaded"
    assert markers.loaded(item) == {"2026-12-08"}
    assert markers.loaded(job.Item("acme", "results")) == set()


@pytest.mark.parametrize(
    ("variable", "value", "message"),
    [
        ("FOZ_JOBS_DAILY_HOUR", "24", "between 0 and 23"),
        ("FOZ_JOBS_DAILY_HOUR", "-1", "between 0 and 23"),
        ("FOZ_JOBS_LOOKBACK_DAYS", "0", "at least 1"),
        ("FOZ_JOBS_MAX_RECORDS", "0", "at least 1"),
    ],
)
def test_out_of_range_settings_are_refused(
    variable: str, value: str, message: str
) -> None:
    with pytest.raises(ValueError, match=f"{variable} must be {message}"):
        job.Config.from_environment({**ENVIRONMENT, variable: value})


def test_queue_without_a_start_day_fails() -> None:
    fake = FakeFoz(at(DAILY_HOUR + 1))
    assert run(make(fake, environment={"FOZ_JOBS_QUEUE_SINCE": ""})) == 1
    assert fake.calls == []


def test_empty_lists_do_nothing() -> None:
    fake = FakeFoz(at(DAILY_HOUR + 1))
    environment = {"FOZ_JOBS_QUEUE": "", "FOZ_JOBS_DAILY": "", "FOZ_JOBS_TODAY": ""}
    assert run(make(fake, environment=environment)) == 0
    assert fake.calls == []


def test_malformed_item_is_refused() -> None:
    with pytest.raises(ValueError, match="source:dataset"):
        job.parse_items("acme")


def test_real_registry_has_no_redistributable_dataset_yet() -> None:
    assert job.redistributable() == []


def test_main_runs_foz_from_path(tmp_path: Path) -> None:
    fake = tmp_path / "foz"
    fake.write_text(
        '#!/bin/sh\necho "foz $*" >> "$FAKE_LOG"\n',
        encoding="utf-8",
    )
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    log = tmp_path / "log"
    environ = {k: v for k, v in os.environ.items() if not k.startswith("FOZ_")}
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        env={
            **environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "FAKE_LOG": str(log),
            "FOZ_JOBS_QUEUE": "acme:items",
            "FOZ_JOBS_QUEUE_SINCE": "2026-01-01",
            "FOZ_JOBS_TIME_BUDGET_SECONDS": "0",
            "FOZ_JOBS_DAILY_HOUR": str((datetime.now(UTC).hour + 12) % 24),
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "queue stops before 2026-01-01" in result.stdout
    assert not log.exists()
