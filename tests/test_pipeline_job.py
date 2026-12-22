"""deploy/railway/pipeline/pipeline.py with a fake ``foz`` and a fake clock."""

import importlib.util
import os
import stat
import subprocess
import sys
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import jinja2
import pytest
import yaml

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "deploy" / "railway" / "pipeline" / "pipeline.py"
GOLD_SCHEMA = REPO / "transform" / "models" / "gold" / "schema.yml"
DAILY_HOUR = 9
GOLD_RELATIONSHIPS = 10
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
        self.environments: dict[str, Mapping[str, str]] = {}
        self.failing = failing

    def clock(self) -> float:
        return self.now

    def run(self, args: Sequence[str], environment: Mapping[str, str]) -> int:
        call = " ".join(args[1:])
        self.calls.append(call)
        self.environments[call] = environment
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


def spec(name: str, *, window: bool = False, parent: str | None = None) -> Any:
    return SimpleNamespace(
        name=name,
        hot_window=object() if window else None,
        pruned_with=None if parent is None else SimpleNamespace(dataset=parent),
    )


DATASETS = [
    spec("company"),
    spec("procurements", window=True),
    spec("procurement_items", parent="procurements"),
    spec("contracts", window=True),
    spec("supplier_totals"),
]
LAKE = {"FOZ_JOBS_ENGINE": "lake"}


def make(
    fake: FakeFoz,
    datasets: Sequence[str] = (),
    environment: dict[str, str] | None = None,
    markers: FakeMarkers | None = None,
    published: Sequence[Any] = (),
) -> Any:
    config = job.Config.from_environment({**ENVIRONMENT, **(environment or {})})
    return job.Pipeline(
        config,
        fake.run,
        fake.clock,
        job.Catalog(lambda: list(datasets), lambda: list(published)),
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


def sampled_calls(fake: FakeFoz) -> set[str]:
    return {
        call
        for call, environment in fake.environments.items()
        if environment.get("FOZ_DBT_SAMPLE") == "true"
    }


@pytest.mark.parametrize(
    ("environment", "transform"),
    [({}, "transform"), (LAKE, "transform --target lake")],
)
def test_record_cap_marks_the_transform_as_a_sample(
    environment: dict[str, str], transform: str
) -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    capped = {"FOZ_JOBS_MAX_RECORDS": "500", **UNLIMITED, **environment}
    assert run(make(fake, environment=capped, published=DATASETS)) == 0
    assert transform in fake.calls
    assert sampled_calls(fake) == {transform}


@pytest.mark.parametrize("environment", [{}, LAKE])
def test_no_record_cap_leaves_the_transform_a_full_run(
    environment: dict[str, str],
) -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    assert run(make(fake, environment=environment, published=DATASETS)) == 0
    assert any(call.startswith("transform") for call in fake.calls)
    assert not sampled_calls(fake)
    assert all("FOZ_DBT_SAMPLE" not in env for env in fake.environments.values())


def test_run_command_adds_its_environment_to_the_inherited_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FOZ_DBT_SAMPLE", raising=False)
    check = ["sh", "-c", 'test "$FOZ_DBT_SAMPLE" = true']
    assert job.run_command(check, {"FOZ_DBT_SAMPLE": "true"}) == 0
    assert job.run_command(check, {}) == 1


def test_a_hand_set_sample_flag_never_reaches_a_step_without_a_cap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_DBT_SAMPLE", "true")
    check = ["sh", "-c", 'test "$FOZ_DBT_SAMPLE" = true']
    assert job.run_command(check, {}) == 1
    assert job.run_command(check, job.SAMPLE_ENVIRONMENT) == 0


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


def lake_calls(fake: FakeFoz) -> list[str]:
    return fake.calls[fake.calls.index("transform --target lake") :]


def test_postgres_is_the_default_engine() -> None:
    assert job.Config.from_environment(ENVIRONMENT).engine == "postgres"
    assert job.Config.from_environment({**ENVIRONMENT, **LAKE}).engine == "lake"


def test_unknown_engine_is_refused() -> None:
    with pytest.raises(ValueError, match="FOZ_JOBS_ENGINE must be postgres or lake"):
        job.Config.from_environment({**ENVIRONMENT, "FOZ_JOBS_ENGINE": "duckdb"})


def test_postgres_engine_never_touches_the_lake_chain() -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    assert run(make(fake, datasets=["readings"], published=DATASETS)) == 0
    window = "--since 2026-12-04 --until 2026-12-10"
    assert fake.calls[:10] == [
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
    assert not [
        call
        for call in fake.calls
        if call.split()[0] in {"publish", "history", "prune"}
        or "--parquet" in call
        or "--target" in call
    ]


def test_lake_engine_runs_the_lake_chain_in_order() -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    pipeline = make(fake, datasets=["contracts"], environment=LAKE, published=DATASETS)
    assert run(pipeline) == 0
    window = "--since 2026-12-04 --until 2026-12-10"
    assert fake.calls[:9] == [
        f"ingest acme readings {window}",
        f"load acme readings {window} --parquet",
        f"ingest acme stations {window}",
        f"load acme stations {window} --parquet",
        "ingest acme alerts --since 2026-12-11",
        "load acme alerts --since 2026-12-11 --parquet",
        f"load acme items {window} --parquet",
        f"load acme results {window} --parquet",
        "transform --target lake",
    ]
    assert fake.calls[9:25] == [
        "publish company",
        "history company",
        "publish procurements",
        "history procurements",
        "history procurements --backfill",
        "publish contracts",
        "history contracts",
        "history contracts --backfill",
        "publish supplier_totals",
        "history supplier_totals",
        "publish procurement_items",
        "history procurement_items",
        "history procurement_items --backfill",
        "snapshot contracts --delta",
        "prune procurements",
        "prune contracts",
    ]
    assert "transform" not in fake.calls


def test_lake_engine_publishes_parents_before_their_children() -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    published = [spec("procurement_items", parent="procurements"), *DATASETS[1:2]]
    assert run(make(fake, environment=LAKE, published=published)) == 0
    chain = lake_calls(fake)
    assert chain.index("publish procurements") < chain.index(
        "publish procurement_items"
    )
    assert chain.index("history procurement_items") < chain.index("prune procurements")


def test_lake_engine_runs_the_queue_loads_with_parquet() -> None:
    fake = FakeFoz(at(DAILY_HOUR + 1))
    assert run(make(fake, environment=LAKE)) == 0
    assert fake.calls[:2] == [
        "ingest acme items --since 2026-12-08",
        "load acme items --since 2026-12-08 --parquet",
    ]


def test_failed_publish_stops_that_dataset_not_the_run() -> None:
    fake = FakeFoz(at(DAILY_HOUR), failing=frozenset({"publish procurements"}))
    assert run(make(fake, environment=LAKE, published=DATASETS)) == 1
    chain = lake_calls(fake)
    assert "history procurements" not in chain
    assert "prune procurements" not in chain
    assert "publish procurement_items" in chain
    assert "history procurement_items" in chain
    assert "publish contracts" in chain
    assert "prune contracts" in chain


def test_failed_history_skips_the_prune_of_that_dataset() -> None:
    fake = FakeFoz(at(DAILY_HOUR), failing=frozenset({"history contracts"}))
    assert run(make(fake, environment=LAKE, published=DATASETS)) == 1
    chain = lake_calls(fake)
    assert "history contracts --backfill" not in chain
    assert "prune contracts" not in chain
    assert "prune procurements" in chain


def test_failed_backfill_skips_the_prune_of_that_dataset() -> None:
    fake = FakeFoz(at(DAILY_HOUR), failing=frozenset({"history contracts --backfill"}))
    assert run(make(fake, environment=LAKE, published=DATASETS)) == 1
    chain = lake_calls(fake)
    assert "history contracts" in chain
    assert "prune contracts" not in chain
    assert "prune procurements" in chain


def test_failed_child_history_skips_the_prune_of_its_parent() -> None:
    fake = FakeFoz(
        at(DAILY_HOUR), failing=frozenset({"history procurement_items --backfill"})
    )
    assert run(make(fake, environment=LAKE, published=DATASETS)) == 1
    chain = lake_calls(fake)
    assert "history procurements --backfill" in chain
    assert "prune procurements" not in chain
    assert "prune contracts" in chain


def test_failed_lake_transform_skips_the_chain_but_not_the_snapshots(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = FakeFoz(at(DAILY_HOUR), failing=frozenset({"transform --target lake"}))
    pipeline = make(fake, datasets=["contracts"], environment=LAKE, published=DATASETS)
    assert run(pipeline) == 1
    assert "snapshot contracts --delta" in fake.calls
    assert not [
        call
        for call in fake.calls
        if call.split()[0] in {"publish", "history", "prune"}
    ]
    assert "transform failed; publish, history and prune skipped" in (
        capsys.readouterr().out
    )


def test_every_step_logs_one_line_with_its_duration(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = FakeFoz(at(DAILY_HOUR + 1))
    assert run(make(fake, environment=LAKE)) == 0
    lines = capsys.readouterr().out.splitlines()
    assert (
        lines[0] == "step foz ingest acme items --since 2026-12-08: exit 0 in 1000.0s"
    )
    assert lines[1] == (
        "step foz load acme items --since 2026-12-08 --parquet: exit 0 in 0.0s"
    )


def test_a_failed_step_logs_its_exit_status(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fake = FakeFoz(at(DAILY_HOUR), failing=frozenset({"publish contracts"}))
    assert run(make(fake, environment=LAKE, published=DATASETS)) == 1
    out = capsys.readouterr().out
    assert "step foz publish contracts: exit 1 in 0.0s" in out
    assert "contracts: publish failed; history and prune skipped" in out


def test_real_registry_lists_internal_datasets_for_publishing() -> None:
    names = [spec.name for spec in job.published()]
    assert "supplier_totals" in names
    assert "procurement_items" in names
    assert "supplier_totals" not in [spec.name for spec in job.load_registry()]


@pytest.mark.parametrize(("value", "engine"), [("", "postgres"), (" lake ", "lake")])
def test_engine_ignores_blank_and_padding(value: str, engine: str) -> None:
    environment = {**ENVIRONMENT, "FOZ_JOBS_ENGINE": value}
    assert job.Config.from_environment(environment).engine == engine


def test_backfill_runs_only_for_datasets_a_prune_touches() -> None:
    fake = FakeFoz(at(DAILY_HOUR))
    assert run(make(fake, environment=LAKE, published=DATASETS)) == 0
    backfills = [call for call in fake.calls if call.endswith("--backfill")]
    assert backfills == [
        "history procurements --backfill",
        "history contracts --backfill",
        "history procurement_items --backfill",
    ]


def relationship_severities() -> list[str]:
    document = yaml.safe_load(GOLD_SCHEMA.read_text("utf-8"))
    return [
        test["relationships"]["config"]["severity"]
        for model in document["models"]
        for column in model.get("columns", [])
        for test in column.get("data_tests", [])
        if isinstance(test, dict) and "relationships" in test
    ]


def rendered(template: str, environment: Mapping[str, str]) -> str:
    def env_var(name: str, default: str = "") -> str:
        return environment.get(name, default)

    return jinja2.Template(template).render(env_var=env_var)


def test_every_gold_relationship_test_follows_the_sample_flag() -> None:
    severities = relationship_severities()
    assert len(severities) == GOLD_RELATIONSHIPS
    for severity in severities:
        assert rendered(severity, {}) == "error"
        assert rendered(severity, {"FOZ_DBT_SAMPLE": ""}) == "error"
        assert rendered(severity, {"FOZ_DBT_SAMPLE": "false"}) == "error"
        assert rendered(severity, job.SAMPLE_ENVIRONMENT) == "warn"
