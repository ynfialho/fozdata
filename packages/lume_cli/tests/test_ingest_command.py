"""Tests for ``lume ingest`` with the fake source on MinIO (acceptance item 5)."""

import json
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any

import pytest
from click.testing import CliRunner, Result
from fake_source import FakeSource, HttpDataset, RowsDataset
from fake_source.clock import FakeClock
from fake_source.lake import FaultyLake, PrefixedLake
from lume_cli import main
from lume_cli.main import build_cli
from lume_common.types import Partition
from lume_http import HttpConfig
from lume_ingest.contract import Source
from lume_ingest.manifest import ManifestStore
from lume_ingest.registry import ENTRY_POINT_GROUP, Registry, load_registry
from lume_ingest.runner import RunnerConfig, iter_ndjson_gzip

DAY = "2026-11-03"
NEXT_DAY = "2026-11-04"
EXIT_USAGE = 2
EXIT_UNHEALTHY = 1
LOG_KEYS = {
    "source",
    "dataset",
    "partition",
    "run_id",
    "records",
    "status",
    "duration_s",
}
CASSETTE = """\
recorded_on: 2026-11-04
interactions:
- request:
    body: null
    headers: {{}}
    method: GET
    uri: https://fake.invalid/items?day={day}
  response:
    body:
      string: '{{"items": [{{"id": 1}}, {{"id": 2}}]}}'
    headers:
      content-type:
      - application/json
    status:
      code: 200
      message: OK
version: 1
"""


def fake_entry_points() -> Registry:
    point = EntryPoint(name="fake", value="fake_source:source", group=ENTRY_POINT_GROUP)
    return load_registry([point])


def registry_of(sources: dict[str, Source]) -> Registry:
    return Registry(sources=sources)


def invoke(
    lake: PrefixedLake,
    clock: FakeClock,
    args: list[str],
    sources: dict[str, Source] | None = None,
) -> Result:
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )
    cli = build_cli(
        load=(lambda: registry_of(sources))
        if sources is not None
        else fake_entry_points,
        lake_factory=lambda: lake,
        config=config,
    )
    return CliRunner().invoke(cli, args)


def lines(result: Result) -> list[dict[str, Any]]:
    return [json.loads(line) for line in result.stdout.splitlines() if line]


def help_text(sources: dict[str, Source] | None = None) -> Result:
    def no_lake() -> PrefixedLake:
        raise AssertionError

    loader = (
        (lambda: registry_of(sources)) if sources is not None else fake_entry_points
    )
    cli = build_cli(load=loader, lake_factory=no_lake)
    return CliRunner().invoke(cli, ["ingest", "--help"])


def test_ingest_help_lists_the_registered_sources() -> None:
    result = help_text()
    assert result.exit_code == 0, result.output
    assert "Registered sources and their datasets:" in result.output
    assert "fake: doubled, rows, files" in result.output
    assert "{fake}" in result.output


def test_help_says_when_no_source_is_registered() -> None:
    result = help_text(sources={})
    assert "No sources are registered." in result.output


def test_ingest_runs_every_dataset_then_skips(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    args = ["ingest", "fake", "--since", DAY, "--until", NEXT_DAY]
    first = invoke(lake, clock, args)
    assert first.exit_code == 0, first.output
    logged = lines(first)
    assert all(set(line) == LOG_KEYS for line in logged)
    assert [
        (line["dataset"], line["partition"], line["status"]) for line in logged
    ] == [
        ("rows", DAY, "complete"),
        ("rows", NEXT_DAY, "complete"),
        ("doubled", DAY, "complete"),
        ("doubled", NEXT_DAY, "complete"),
        ("files", DAY, "complete"),
        ("files", NEXT_DAY, "complete"),
    ]
    second = invoke(lake, clock, args)
    assert {line["status"] for line in lines(second)} == {"skipped"}


def test_ingest_one_dataset_with_force(lake: PrefixedLake, clock: FakeClock) -> None:
    args = ["ingest", "fake", "rows", "--since", DAY]
    first = lines(invoke(lake, clock, args))
    forced = lines(invoke(lake, clock, [*args, "--force"]))
    assert [line["dataset"] for line in first] == ["rows"]
    assert forced[0]["status"] == "complete"
    assert forced[0]["run_id"] != first[0]["run_id"]


def test_max_records_completes_a_sample(lake: PrefixedLake, clock: FakeClock) -> None:
    args = ["ingest", "fake", "rows", "--since", DAY, "--max-records", "1"]
    result = invoke(lake, clock, args)
    assert result.exit_code == 0, result.output
    assert [(line["status"], line["records"]) for line in lines(result)] == [
        ("complete", 1)
    ]


def test_blocked_dependent_exits_non_zero(lake: PrefixedLake, clock: FakeClock) -> None:
    result = invoke(lake, clock, ["ingest", "fake", "doubled", "--since", DAY])
    assert result.exit_code == EXIT_UNHEALTHY
    assert lines(result)[0]["status"] == "blocked"


@pytest.mark.parametrize(
    "args",
    [
        ["ingest", "fake", "nope", "--since", DAY],
        ["ingest", "other", "--since", DAY],
        ["ingest", "fake", "--since", NEXT_DAY, "--until", DAY],
        ["ingest", "fake"],
        ["ingest", "fake", "--since", DAY, "--max-records", "0"],
    ],
)
def test_usage_errors(lake: PrefixedLake, clock: FakeClock, args: list[str]) -> None:
    assert invoke(lake, clock, args).exit_code == EXIT_USAGE


def test_cassette_replays_recorded_http(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    folder = tmp_path / "fake" / "items"
    folder.mkdir(parents=True)
    (folder / f"{DAY}.yaml").write_text(CASSETTE.format(day=DAY))
    sources: dict[str, Source] = {"fake": FakeSource("fake", (HttpDataset("items"),))}
    args = [
        "ingest",
        "fake",
        "--since",
        DAY,
        "--cassette",
        "--cassette-dir",
        str(tmp_path),
    ]
    result = invoke(lake, clock, args, sources=sources)
    assert result.exit_code == 0, result.output
    assert lines(result)[0]["records"] == len([1, 2])
    manifest = ManifestStore(lake).latest(Partition("fake", "items", DAY), 1)
    assert manifest is not None
    stored = [
        r for key in manifest.files for r in iter_ndjson_gzip(lake.get_bytes(key))
    ]
    assert stored == [{"id": 1}, {"id": 2}]


def test_missing_cassette_fails_the_partition(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    sources: dict[str, Source] = {"fake": FakeSource("fake", (RowsDataset("rows"),))}
    args = [
        "ingest",
        "fake",
        "--since",
        DAY,
        "--cassette",
        "--cassette-dir",
        str(tmp_path),
    ]
    result = invoke(lake, clock, args, sources=sources)
    assert result.exit_code == EXIT_UNHEALTHY
    assert "no cassette" in lines(result)[0]["error"]


def test_main_runs_the_console_script(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    point = EntryPoint(name="fake", value="fake_source:source", group=ENTRY_POINT_GROUP)

    def installed(group: str) -> list[EntryPoint]:
        assert group == ENTRY_POINT_GROUP
        return [point]

    monkeypatch.setattr("lume_ingest.registry.entry_points", installed)

    def quiet(level: str) -> None:
        del level

    monkeypatch.setattr(main, "configure_logging", quiet)
    monkeypatch.setattr("sys.argv", ["lume", "ingest", "--help"])
    with pytest.raises(SystemExit) as exit_info:
        main.main()
    assert exit_info.value.code == 0
    assert "fake: doubled, rows, files" in capsys.readouterr().out


BROKEN_POINTS = [
    EntryPoint(name="fake", value="fake_source:source", group=ENTRY_POINT_GROUP),
    EntryPoint(name="ghost", value="no_such_module:source", group=ENTRY_POINT_GROUP),
]


def test_help_names_a_broken_source_and_still_lists_the_others() -> None:
    cli = build_cli(load=lambda: load_registry(BROKEN_POINTS))
    result = CliRunner().invoke(cli, ["ingest", "--help"])
    assert result.exit_code == 0, result.output
    assert "fake: doubled, rows, files" in result.output
    assert "ghost: BROKEN (ModuleNotFoundError" in result.output


def test_ingesting_a_broken_source_fails_cleanly() -> None:
    cli = build_cli(load=lambda: load_registry(BROKEN_POINTS))
    result = CliRunner().invoke(cli, ["ingest", "ghost", "--since", DAY])
    assert result.exit_code == EXIT_UNHEALTHY
    assert "source 'ghost' is broken: ModuleNotFoundError" in result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert "Traceback" not in result.output


def test_cassette_does_not_swallow_the_dataset(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    folder = tmp_path / "fake" / "items"
    folder.mkdir(parents=True)
    (folder / f"{DAY}.yaml").write_text(CASSETTE.format(day=DAY))
    sources: dict[str, Source] = {
        "fake": FakeSource("fake", (HttpDataset("items"), RowsDataset("rows")))
    }
    args = ["ingest", "fake", "--cassette", "items", "--since", DAY]
    result = invoke(lake, clock, [*args, "--cassette-dir", str(tmp_path)], sources)
    assert result.exit_code == 0, result.output
    assert [line["dataset"] for line in lines(result)] == ["items"]


def test_cassette_without_a_cassettes_folder_asks_for_one(
    lake: PrefixedLake,
    clock: FakeClock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.chdir(tmp_path)
    args = ["ingest", "fake", "rows", "--since", DAY, "--cassette"]
    result = invoke(lake, clock, args)
    assert result.exit_code == EXIT_USAGE
    assert "--cassette-dir" in result.output


def test_lake_from_settings_uses_lake_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LUME_LAKE_ACCESS_KEY", "key")
    monkeypatch.setenv("LUME_LAKE_SECRET_KEY", "secret")
    assert main.lake_from_settings() is not None


def test_bare_cassette_flag_uses_the_default_folder(
    lake: PrefixedLake,
    clock: FakeClock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    folder = tmp_path / "tests" / "cassettes" / "fake" / "items"
    folder.mkdir(parents=True)
    (folder / f"{DAY}.yaml").write_text(CASSETTE.format(day=DAY))
    nested = tmp_path / "packages" / "deep"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)
    sources: dict[str, Source] = {"fake": FakeSource("fake", (HttpDataset("items"),))}
    args = ["ingest", "fake", "--since", DAY, "--until", DAY, "--cassette"]
    result = invoke(lake, clock, args, sources=sources)
    assert result.exit_code == 0, result.output
    forced = invoke(lake, clock, [*args[:-1], "--cassette", "--force"], sources)
    assert forced.exit_code == 0, forced.output
    assert lines(forced)[0]["status"] == "complete"


def test_request_missing_from_the_cassette_fails(
    lake: PrefixedLake, clock: FakeClock, tmp_path: Path
) -> None:
    folder = tmp_path / "fake" / "items"
    folder.mkdir(parents=True)
    (folder / f"{DAY}.yaml").write_text(CASSETTE.format(day=NEXT_DAY))
    sources: dict[str, Source] = {"fake": FakeSource("fake", (HttpDataset("items"),))}
    args = [
        "ingest",
        "fake",
        "--since",
        DAY,
        "--cassette",
        "--cassette-dir",
        str(tmp_path),
    ]
    result = invoke(lake, clock, args, sources=sources)
    assert result.exit_code == EXIT_UNHEALTHY
    assert lines(result)[0]["status"] == "failed"


def test_source_hosts_include_dataset_overrides() -> None:
    own = HttpConfig(base_url="https://own.invalid/api", requests_per_second=1.0)
    source = FakeSource("fake", (RowsDataset("a"), RowsDataset("b", http_config=own)))
    assert main.source_hosts(source) == {"fake.invalid", "own.invalid"}


def test_lake_errors_print_json_and_exit_non_zero(
    lake: PrefixedLake, clock: FakeClock
) -> None:
    def rows_down(operation: str, key: str) -> bool:
        return "/rows/" in key

    faulty = FaultyLake(lake, rows_down)
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )
    cli = build_cli(load=fake_entry_points, lake_factory=lambda: faulty, config=config)
    result = CliRunner().invoke(cli, ["ingest", "fake", "--since", DAY])
    assert result.exit_code == EXIT_UNHEALTHY
    statuses = [(line["dataset"], line["status"]) for line in lines(result)]
    assert statuses == [
        ("rows", "failed"),
        ("doubled", "failed"),
        ("files", "complete"),
    ]
