"""deploy/railway/pipeline/pipeline.py with a fake ``lume`` and a fake clock."""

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
    "LUME_JOBS_DAILY": "acme:readings acme:stations",
    "LUME_JOBS_TODAY": "acme:alerts",
    "LUME_JOBS_QUEUE": "acme:items acme:results",
    "LUME_JOBS_QUEUE_SINCE": "2026-12-08",
    "LUME_JOBS_LOOKBACK_DAYS": "7",
    "LUME_JOBS_DAILY_HOUR": str(DAILY_HOUR),
    "LUME_JOBS_TIME_BUDGET_SECONDS": str(BUDGET),
    "LUME_TIMEZONE": "America/Sao_Paulo",
}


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


class FakeLume:
    def __init__(
        self,
        start: float,
        failing: frozenset[str] = frozenset(),
        queue_status: str = "complete",
    ) -> None:
        self.now = start
        self.calls: list[str] = []
        self.failing = failing
        self.queue_status = queue_status

    def clock(self) -> float:
        return self.now

    def run(self, args: Sequence[str], capture: bool) -> tuple[int, str]:
        call = " ".join(args[1:])
        self.calls.append(call)
        if args[1] == "ingest" and capture:
            self.now += DAY_SECONDS
        failed = any(call.startswith(prefix) for prefix in self.failing)
        status = "failed" if failed else self.queue_status
        output = f'{{"partition": "{args[-1]}", "status": "{status}"}}\n'
        return (1 if failed else 0), (output if capture else "")


def make(
    fake: FakeLume,
    datasets: Sequence[str] = (),
    environment: dict[str, str] | None = None,
) -> Any:
    config = job.Config.from_environment({**ENVIRONMENT, **(environment or {})})
    return job.Pipeline(config, fake.run, fake.clock, lambda: list(datasets))


def run(pipeline: Any) -> int:
    code: int = pipeline.run()
    return code


def test_other_hours_skip_the_daily_part() -> None:
    fake = FakeLume(at(DAILY_HOUR + 1))
    assert run(make(fake)) == 0
    assert not [call for call in fake.calls if "--until" in call]
    assert "transform" not in fake.calls
    assert fake.calls[0] == "ingest acme items --since 2026-12-08"


def test_daily_hour_runs_the_daily_part_then_the_queue(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = FakeLume(at(DAILY_HOUR))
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
    assert '"partition": "2026-12-08"' in capsys.readouterr().out


def test_failed_daily_step_still_transforms_and_exits_1() -> None:
    fake = FakeLume(at(DAILY_HOUR), failing=frozenset({"ingest acme readings --"}))
    assert run(make(fake)) == 1
    assert "transform" in fake.calls
    assert any(call.startswith("ingest acme stations") for call in fake.calls)


def test_no_redistributable_dataset_writes_no_snapshot(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = FakeLume(at(DAILY_HOUR))
    assert run(make(fake)) == 0
    assert not [call for call in fake.calls if call.startswith("snapshot")]
    assert "no redistributable dataset" in capsys.readouterr().out


def test_budget_stops_before_a_new_day(capsys: pytest.CaptureFixture[str]) -> None:
    fake = FakeLume(at(DAILY_HOUR + 1))
    assert run(make(fake)) == 0
    started = [call for call in fake.calls if call.startswith("ingest acme items")]
    assert started == [
        "ingest acme items --since 2026-12-08",
        "ingest acme items --since 2026-12-09",
    ]
    assert "ingest acme results --since 2026-12-09" in fake.calls
    assert "queue stops before 2026-12-10" in capsys.readouterr().out


def test_failed_day_stops_the_queue_and_exits_1() -> None:
    fake = FakeLume(
        at(DAILY_HOUR + 1),
        failing=frozenset({"ingest acme results --since 2026-12-08"}),
    )
    assert run(make(fake, environment={"LUME_JOBS_TIME_BUDGET_SECONDS": "1e9"})) == 1
    assert fake.calls[-1] == "ingest acme results --since 2026-12-08"
    assert "load acme results --since 2026-12-08" not in fake.calls


def test_skipped_day_is_not_loaded_again() -> None:
    fake = FakeLume(at(DAILY_HOUR + 1), queue_status="skipped")
    environment = {"LUME_JOBS_TIME_BUDGET_SECONDS": "1e9"}
    assert run(make(fake, environment=environment)) == 0
    assert not [call for call in fake.calls if call.startswith("load")]
    assert fake.calls[-1] == "ingest acme results --since 2026-12-10"


def test_queue_without_a_start_day_fails() -> None:
    fake = FakeLume(at(DAILY_HOUR + 1))
    assert run(make(fake, environment={"LUME_JOBS_QUEUE_SINCE": ""})) == 1
    assert fake.calls == []


def test_empty_lists_do_nothing() -> None:
    fake = FakeLume(at(DAILY_HOUR + 1))
    environment = {"LUME_JOBS_QUEUE": "", "LUME_JOBS_DAILY": "", "LUME_JOBS_TODAY": ""}
    assert run(make(fake, environment=environment)) == 0
    assert fake.calls == []


def test_malformed_item_is_refused() -> None:
    with pytest.raises(ValueError, match="source:dataset"):
        job.parse_items("acme")


def test_real_registry_has_no_redistributable_dataset_yet() -> None:
    assert job.redistributable() == []


def test_main_runs_lume_from_path(tmp_path: Path) -> None:
    fake = tmp_path / "lume"
    fake.write_text(
        '#!/bin/sh\necho "lume $*" >> "$FAKE_LOG"\necho \'{"status": "complete"}\'\n',
        encoding="utf-8",
    )
    fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
    log = tmp_path / "log"
    environ = {k: v for k, v in os.environ.items() if not k.startswith("LUME_")}
    result = subprocess.run(
        [sys.executable, str(SCRIPT)],
        env={
            **environ,
            "PATH": f"{tmp_path}:{os.environ['PATH']}",
            "FAKE_LOG": str(log),
            "LUME_JOBS_QUEUE": "acme:items",
            "LUME_JOBS_QUEUE_SINCE": "2026-01-01",
            "LUME_JOBS_TIME_BUDGET_SECONDS": "0",
            "LUME_JOBS_DAILY_HOUR": "99",
        },
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "queue stops before 2026-01-01" in result.stdout
    assert not log.exists()
