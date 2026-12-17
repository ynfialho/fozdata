"""Tests for ``foz verify`` with the fake source (T8 acceptance items).

- ``foz verify --kind source_dataset`` passes on the fake source:
  test_verify_source_dataset_passes_on_the_fake_source.
- A wrong expectation exits 1 and the report says which item and why:
  test_wrong_expectation_exits_1_and_the_report_says_why.
- Invalid YAML fails with a message pointing at the line:
  test_invalid_yaml_exits_2_pointing_at_the_line.
"""

import json
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Any

import click
import pytest
from click.testing import CliRunner, Result
from fake_source import FakeSource, RowsDataset, make_source
from fake_source.clock import FakeClock
from fake_source.database import connect_postgres
from fake_source.lake import PrefixedLake, prefixed_parquet
from fake_source.site import static_site
from foz_bronze.loader import connect
from foz_cli.main import Providers, build_cli
from foz_cli.verify.bronze_table import audit_parquet, loaded_keys
from foz_cli.verify.context import ApiReply, Context, WebSite
from foz_cli.verify.schema import BronzeTableItem
from foz_common.types import Partition
from foz_ingest.contract import Source
from foz_ingest.registry import Registry
from foz_ingest.runner import RunnerConfig
from psycopg import Connection, sql

REPO = Path(__file__).resolve().parents[3]
FAKE_MAP = REPO / "features" / "fake.yaml"
EXIT_FAILED = 1
EXIT_INVALID = 2
DOWN = "postgresql://nobody@127.0.0.1:1/none?connect_timeout=2"


def no_lake() -> PrefixedLake:
    raise AssertionError


def no_database() -> Connection[Any]:
    raise AssertionError


def verify(
    args: list[str],
    report_dir: Path,
    source: Source | None = None,
    lake: Callable[[], PrefixedLake] = no_lake,
    database: Callable[[], Connection[Any]] = no_database,
) -> Result:
    fake = source or make_source()
    clock = FakeClock()
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )
    cli = build_cli(
        load=lambda: Registry(sources={fake.name: fake}),
        lake_factory=lake,
        config=config,
        connection_factory=database,
        providers=Providers(web=static_site, parquet=lambda: prefixed_parquet(lake())),
    )
    return CliRunner().invoke(cli, ["verify", *args, "--report-dir", str(report_dir)])


def report_of(folder: Path) -> dict[str, Any]:
    return json.loads((folder / "report.json").read_text())


def statuses(folder: Path) -> dict[str, str]:
    return {item["id"]: item["status"] for item in report_of(folder)["items"]}


def write(folder: Path, name: str, text: str) -> Path:
    path = folder / name
    path.write_text(text, encoding="utf-8")
    return path


def test_verify_source_dataset_passes_on_the_fake_source(
    lake: PrefixedLake, tmp_path: Path
) -> None:
    args = ["--kind", "source_dataset", "--features", str(FAKE_MAP)]
    result = verify(args, tmp_path, lake=lambda: lake)
    assert result.exit_code == 0, result.output
    assert statuses(tmp_path) == {
        "source.fake.rows": "pass",
        "source.fake.files": "pass",
    }
    assert "2 passed, 0 failed, 0 skipped." in result.output
    assert '"status": "complete"' not in result.output
    assert (tmp_path / "report.md").is_file()
    assert (tmp_path / "screens").is_dir()


def test_wrong_expectation_exits_1_and_the_report_says_why(
    lake: PrefixedLake, tmp_path: Path
) -> None:
    path = write(
        tmp_path,
        "wrong.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n"
        "  expect: {min_records: 3, unique: [id], not_null: [id]}\n"
        "- id: source.fake.rows_wrong\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03 --until 2026-11-04\n"
        "  expect:\n"
        "    min_records: 999\n"
        "    unique: [id]\n"
        "    not_null: [missing]\n",
    )
    out = tmp_path / "out"
    result = verify(["--features", str(path)], out, lake=lambda: lake)
    assert result.exit_code == EXIT_FAILED, result.output
    assert statuses(out) == {
        "source.fake.rows": "pass",
        "source.fake.rows_wrong": "fail",
    }
    scope = "fake.rows 2026-11-03..2026-11-04"
    markdown = (out / "report.md").read_text()
    assert f"## FAIL `source.fake.rows_wrong` ({path}:5)" in markdown
    assert f"- min_records: expected at least 999, got 6 ({scope})" in markdown
    assert f"- unique id: 3 repeated record(s), e.g. [0] ({scope})" in markdown
    assert (
        f"- not_null missing: 6 record(s) missing or null, first is record 1 ({scope})"
    ) in markdown
    assert "FAIL   source.fake.rows_wrong" in result.output


def test_invalid_yaml_exits_2_pointing_at_the_line(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "broken.yaml",
        "- id: source.fake.rows\n  kind: source_dataset\n  run: 'unclosed\n",
    )
    write(tmp_path, "report.md", "stale")
    write(tmp_path, "report.json", "{}")
    result = verify(["--features", str(path)], tmp_path)
    assert result.exit_code == EXIT_INVALID
    assert f"Error: {path}:4: invalid YAML" in result.output
    assert not (tmp_path / "report.md").exists()
    assert not (tmp_path / "report.json").exists()


def test_unknown_expect_key_exits_2_pointing_at_the_line(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "typo.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n"
        "  expect:\n"
        "    min_record: 1\n",
    )
    result = verify(["--features", str(path)], tmp_path)
    assert result.exit_code == EXIT_INVALID
    assert f"{path}:5: expect.min_record: unknown key" in result.output


def test_failing_command_fails_the_item_with_its_output(
    lake: PrefixedLake, tmp_path: Path
) -> None:
    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.fake.nothing\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake nothing --since 2026-11-03\n"
        "- id: source.fake.later\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-04 --until 2026-11-03\n",
    )
    result = verify(["--features", str(path)], tmp_path, lake=lambda: lake)
    assert result.exit_code == EXIT_FAILED
    items = report_of(tmp_path)["items"]
    assert items[0]["reasons"] == [
        "`foz ingest fake nothing --since 2026-11-03` exited 2"
    ]
    assert "has no datasets ['nothing']" in items[0]["output"]
    assert items[1]["reasons"][0].endswith("exited 2")
    assert "--until must not be before --since" in items[1]["output"]


def test_partition_without_a_complete_run_fails(
    lake: PrefixedLake, tmp_path: Path
) -> None:
    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n",
    )

    def fresh_each_time() -> PrefixedLake:
        return PrefixedLake(lake.inner)

    result = verify(["--features", str(path)], tmp_path, lake=fresh_each_time)
    assert result.exit_code == EXIT_FAILED
    (item,) = report_of(tmp_path)["items"]
    assert item["reasons"] == [
        "partition 2026-11-03 has no complete run (fake.rows 2026-11-03..2026-11-03)",
        "min_records: expected at least 1, got 0 (fake.rows 2026-11-03..2026-11-03)",
    ]


def test_errors_inside_an_item_fail_only_that_item(
    tmp_path: Path, chromium: None
) -> None:
    def down() -> PrefixedLake:
        msg = "lake is down"
        raise ConnectionError(msg)

    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n"
        "- id: web.fake.home\n  kind: page\n  url: /\n",
    )
    result = verify(["--features", str(path)], tmp_path, lake=down)
    assert result.exit_code == EXIT_FAILED
    assert statuses(tmp_path) == {"source.fake.rows": "fail", "web.fake.home": "pass"}
    item = report_of(tmp_path)["items"][0]
    assert item["reasons"] == [
        "`foz ingest fake rows --since 2026-11-03 --today 2026-12-10` exited 1"
    ]
    assert "ConnectionError: lake is down" in item["output"]


def test_errors_after_the_command_fail_only_that_item(
    lake: PrefixedLake, tmp_path: Path
) -> None:
    calls: list[int] = []

    def fails_second_time() -> PrefixedLake:
        calls.append(1)
        if len(calls) > 1:
            msg = "lake is down"
            raise ConnectionError(msg)
        return lake

    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n",
    )
    result = verify(["--features", str(path)], tmp_path, lake=fails_second_time)
    assert result.exit_code == EXIT_FAILED
    (item,) = report_of(tmp_path)["items"]
    assert item["reasons"] == ["ConnectionError: lake is down"]


@dataclass
class InterruptedDataset(RowsDataset):
    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> Iterable[Partition]:
        raise KeyboardInterrupt


def test_ctrl_c_stops_the_whole_run(lake: PrefixedLake, tmp_path: Path) -> None:
    source = FakeSource("fake", (InterruptedDataset("rows"),))
    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n"
        "- id: web.fake.home\n  kind: page\n  url: /\n",
    )
    result = verify(["--features", str(path)], tmp_path, source, lambda: lake)
    assert result.exit_code == EXIT_FAILED
    assert "Aborted!" in result.output
    assert "web.fake.home" not in result.output
    assert not (tmp_path / "report.json").exists()


class FakeApi:
    def __init__(self, reply: ApiReply) -> None:
        self.reply = reply
        self.calls: list[str] = []

    def __call__(self) -> "FakeApi":
        return self

    def __enter__(self) -> "FakeApi":
        return self

    def __exit__(self, *exc: object) -> None:
        return None

    def request(
        self,
        method: str,
        target: str,
        body: bytes = b"",
        headers: Mapping[str, str] | None = None,
    ) -> ApiReply:
        self.calls.append(f"{method} {target}")
        return self.reply


def test_api_route_is_called_and_page_is_opened(tmp_path: Path, chromium: None) -> None:
    api = FakeApi(ApiReply(200, b"{}", 0.01))
    args = ["--features", str(FAKE_MAP), "--kind", "api_route"]
    cli = build_cli(
        load=lambda: Registry(sources={}),
        providers=Providers(api=api, web=static_site),
    )
    result = CliRunner().invoke(cli, ["verify", *args, "--report-dir", str(tmp_path)])
    assert result.exit_code == 0, result.output
    assert "PASS   api.fake.health" in result.output
    assert api.calls == ["GET /v1/health"]
    result = verify(["--features", str(FAKE_MAP), "--id", "web.fake.home"], tmp_path)
    assert result.exit_code == 0, result.output
    assert statuses(tmp_path) == {"web.fake.home": "pass"}
    assert (tmp_path / "screens" / "web.fake.home.png").is_file()


def test_unknown_id_is_a_usage_error(tmp_path: Path) -> None:
    result = verify(["--features", str(FAKE_MAP), "--id", "nope"], tmp_path)
    assert result.exit_code == EXIT_INVALID
    assert "no feature items with id nope" in result.output


def test_no_items_for_a_kind_says_so_and_exits_1(tmp_path: Path) -> None:
    path = write(tmp_path, "pages.yaml", "- id: web.a\n  kind: page\n  url: /\n")
    result = verify(["--features", str(path), "--kind", "bronze_table"], tmp_path)
    assert result.exit_code == EXIT_FAILED
    assert (
        f"No feature items of kind bronze_table in {path}. Nothing was verified."
    ) in result.output


def test_default_features_skip_the_test_only_map(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    folder = tmp_path / "features"
    folder.mkdir()
    write(folder, "fake.yaml", FAKE_MAP.read_text())
    nested = tmp_path / "a" / "b"
    nested.mkdir(parents=True)
    monkeypatch.chdir(nested)
    result = verify([], tmp_path / "out")
    assert result.exit_code == EXIT_FAILED
    assert "No feature maps in" in result.output
    assert "fake.yaml" in result.output


def test_without_a_features_folder_asks_for_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    result = verify([], tmp_path / "out")
    assert result.exit_code == EXIT_INVALID
    assert "pass --features" in result.output


def test_bronze_item_of_the_fake_map_passes(
    lake: PrefixedLake, tmp_path: Path, source: str
) -> None:
    renamed = FAKE_MAP.read_text().replace("fake", source)
    fake_map = write(tmp_path, "fake.yaml", renamed)
    args = ["--features", str(fake_map), "--kind", "bronze_table"]
    out = tmp_path / "out"
    result = verify(args, out, make_source(source), lambda: lake, connect_postgres)
    assert result.exit_code == 0, result.output
    assert statuses(out) == {f"bronze.{source}.rows": "pass"}


def test_bronze_table_misses_are_explained(
    lake: PrefixedLake, tmp_path: Path, source: str
) -> None:
    write(tmp_path, "samples.yaml", f"source: {source}\n")
    path = write(
        tmp_path,
        "bronze.yaml",
        "- id: bronze.fake.rows\n"
        "  kind: bronze_table\n"
        "  source: '{sample.source}'\n"
        "  dataset: rows\n"
        "  run:\n"
        "    - foz ingest {sample.source} rows --since 2026-11-03 --until 2026-11-04\n"
        "    - foz load {sample.source} rows --since 2026-11-03 --until 2026-11-04\n"
        "  expect:\n"
        "    min_records: 7\n"
        "    unique: [id, [id, day]]\n"
        "    not_null: [day, missing]\n"
        "- id: bronze.fake.files\n"
        "  kind: bronze_table\n"
        "  source: '{sample.source}'\n"
        "  dataset: files\n",
    )
    out = tmp_path / "out"
    result = verify(
        ["--features", str(path)],
        out,
        make_source(source),
        lambda: lake,
        connect_postgres,
    )
    assert result.exit_code == EXIT_FAILED, result.output
    table = f"bronze.{source}__rows"
    rows, files = report_of(out)["items"]
    assert rows["reasons"] == [
        f"min_records: expected at least 7, got 6 ({table})",
        f"unique id: 3 repeated row(s), e.g. [0] ({table})",
        f"not_null missing: 6 row(s) missing or null ({table})",
    ]
    assert files["reasons"] == [f"table bronze.{source}__files does not exist"]


def test_bronze_item_fails_when_postgres_is_down(tmp_path: Path) -> None:
    def down() -> Connection[Any]:
        return connect(DOWN)

    path = write(
        tmp_path,
        "map.yaml",
        "- id: bronze.fake.rows\n  kind: bronze_table\n  source: fake\n"
        "  dataset: rows\n",
    )
    result = verify(["--features", str(path)], tmp_path, database=down)
    assert result.exit_code == EXIT_FAILED
    (item,) = report_of(tmp_path)["items"]
    assert item["reasons"][0].startswith("cannot connect to Postgres")


class BrokenClose:
    def __init__(self, closed: list[str], name: str) -> None:
        self.closed = closed
        self.name = name

    def __call__(self) -> "BrokenClose":
        return self

    def __enter__(self) -> "BrokenClose":
        return self

    def __exit__(self, *exc: object) -> None:
        self.closed.append(self.name)
        msg = f"{self.name} will not close"
        raise OSError(msg)

    def request(
        self,
        method: str,
        target: str,
        body: bytes = b"",
        headers: Mapping[str, str] | None = None,
    ) -> ApiReply:
        return ApiReply(200, b"{}", 0.01)


class BrokenSite:
    def __init__(self, closed: list[str]) -> None:
        self.closed = closed
        self.served = static_site()

    def __enter__(self) -> WebSite:
        return self.served.__enter__()

    def __exit__(self, *exc: object) -> None:
        self.served.__exit__(None, None, None)
        self.closed.append("site")
        msg = "site will not close"
        raise OSError(msg)


def test_every_resource_closes_and_the_report_is_written_when_one_fails(
    tmp_path: Path, chromium: None
) -> None:
    closed: list[str] = []
    api = BrokenClose(closed, "api")
    path = write(
        tmp_path,
        "map.yaml",
        "- id: api.a\n  kind: api_route\n  request: GET /v1/a\n"
        "- id: web.a\n  kind: page\n  url: /\n",
    )
    cli = build_cli(
        load=lambda: Registry(sources={}),
        providers=Providers(api=api, web=lambda: BrokenSite(closed)),
    )
    result = CliRunner().invoke(
        cli, ["verify", "--features", str(path), "--report-dir", str(tmp_path)]
    )
    assert result.exit_code == 1
    assert "closing the API or site failed: site will not close" in result.output
    assert sorted(closed) == ["api", "site"]
    assert statuses(tmp_path) == {"api.a": "pass", "web.a": "pass"}


def test_a_new_run_removes_screenshots_of_the_last(
    tmp_path: Path, chromium: None
) -> None:
    screens = tmp_path / "screens"
    screens.mkdir()
    (screens / "web.old.png").write_bytes(b"old")
    result = verify(["--features", str(FAKE_MAP), "--id", "web.fake.home"], tmp_path)
    assert result.exit_code == 0, result.output
    assert sorted(path.name for path in screens.iterdir()) == ["web.fake.home.png"]


LIVE_MAP = (
    "- id: source.fake.rows\n"
    "  kind: source_dataset\n"
    "  run: foz ingest fake rows --since 2026-11-03 --cassette\n"
    "  expect: {min_records: 999, unique: [[id, day]], not_null: [id, day]}\n"
    "- id: bronze.fake.rows\n"
    "  kind: bronze_table\n"
    "  source: fake\n"
    "  dataset: rows\n"
    "  run: foz load fake rows --since 2026-11-03\n"
)


def live_verify(
    lake: PrefixedLake, tmp_path: Path, rows: RowsDataset
) -> tuple[Result, Path]:
    path = write(tmp_path, "map.yaml", LIVE_MAP)
    out = tmp_path / "out"
    result = verify(
        ["--live", "--features", str(path)],
        out,
        FakeSource("fake", (rows,)),
        lake=lambda: lake,
    )
    return result, out


def test_live_ingests_the_last_week_without_the_cassette(
    lake: PrefixedLake, tmp_path: Path
) -> None:
    rows = RowsDataset("rows")
    result, out = live_verify(lake, tmp_path, rows)
    assert result.exit_code == 0, result.output
    assert statuses(out) == {"source.fake.rows": "pass"}
    assert sorted(rows.fetched) == [f"2026-12-{day:02d}" for day in range(3, 11)]


def test_live_fails_a_source_that_breaks(lake: PrefixedLake, tmp_path: Path) -> None:
    result, out = live_verify(lake, tmp_path, RowsDataset("rows", fail_after=1))
    assert result.exit_code == EXIT_FAILED
    assert statuses(out) == {"source.fake.rows": "fail"}


def test_live_requires_at_least_one_record(lake: PrefixedLake, tmp_path: Path) -> None:
    result, out = live_verify(lake, tmp_path, RowsDataset("rows", rows=0))
    assert result.exit_code == EXIT_FAILED
    assert "min_records: expected at least 1, got 0" in (out / "report.md").read_text()


def test_live_rejects_another_kind(tmp_path: Path) -> None:
    result = verify(["--live", "--kind", "page"], tmp_path)
    assert result.exit_code == EXIT_INVALID
    assert "--live only checks source_dataset" in result.output


def test_live_skips_an_item_that_opts_out(lake: PrefixedLake, tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n"
        "  live: false\n"
        "  live_reason: too big\n",
    )
    rows = RowsDataset("rows")
    result = verify(
        ["--live", "--features", str(path)],
        tmp_path / "out",
        FakeSource("fake", (rows,)),
        lake=lambda: lake,
    )
    assert result.exit_code == 0, result.output
    assert statuses(tmp_path / "out") == {"source.fake.rows": "skip"}
    assert rows.fetched == []


def test_live_opt_out_needs_a_reason(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.fake.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest fake rows --since 2026-11-03\n"
        "  live: false\n",
    )
    result = verify(["--features", str(path)], tmp_path / "out")
    assert result.exit_code == EXIT_INVALID
    assert "live: false needs a live_reason" in result.output


def test_live_fails_an_unregistered_source_naming_the_live_command(
    lake: PrefixedLake, tmp_path: Path
) -> None:
    path = write(
        tmp_path,
        "map.yaml",
        "- id: source.gone.rows\n"
        "  kind: source_dataset\n"
        "  run: foz ingest gone rows --since 2026-11-03 --cassette\n",
    )
    result = verify(
        ["--live", "--features", str(path)], tmp_path / "out", lake=lambda: lake
    )
    assert result.exit_code == EXIT_FAILED
    reasons = report_of(tmp_path / "out")["items"][0]["reasons"]
    assert reasons == [
        "`foz ingest gone rows --since 2026-11-03 --cassette`: "
        "source 'gone' is not registered"
    ]


def bronze_rows_map(folder: Path, source: str, *, parquet: bool = True) -> Path:
    flag = "" if parquet else " --no-parquet"
    return write(
        folder,
        "bronze.yaml",
        f"- id: bronze.{source}.rows\n"
        "  kind: bronze_table\n"
        f"  source: {source}\n"
        "  dataset: rows\n"
        "  run:\n"
        f"    - foz ingest {source} rows --since 2026-11-03 --until 2026-11-04\n"
        f"    - foz load {source} rows --since 2026-11-03 --until 2026-11-04{flag}\n"
        "  expect: {min_records: 6}\n",
    )


def test_bronze_item_audits_only_the_partitions_it_loaded_with_parquet(
    lake: PrefixedLake, tmp_path: Path, db: Connection[Any], source: str
) -> None:
    def run(path: Path, out: Path) -> Result:
        return verify(
            ["--features", str(path)],
            out,
            make_source(source),
            lambda: lake,
            connect_postgres,
        )

    without = bronze_rows_map(tmp_path, source, parquet=False)
    assert run(without, tmp_path / "a").exit_code == 0
    one_day = write(
        tmp_path,
        "one_day.yaml",
        f"- id: bronze.{source}.rows\n"
        "  kind: bronze_table\n"
        f"  source: {source}\n"
        "  dataset: rows\n"
        f"  run: foz load {source} rows --since=2026-11-04\n"
        "  expect: {min_records: 6}\n",
    )
    result = run(one_day, tmp_path / "b")
    assert result.exit_code == 0, result.output
    item = BronzeTableItem(
        id=f"bronze.{source}.rows", kind="bronze_table", source=source, dataset="rows"
    )
    with prefixed_parquet(lake) as store:
        reasons = audit_parquet(db, store, item, {"2026-11-03", "2026-11-04"})
    assert len(reasons) == 1
    assert reasons[0].startswith(
        f"parquet bronze/{source}/rows/2026-11-03/ has no file"
    )


def test_bronze_item_reports_a_latest_file_of_another_run_or_content(
    lake: PrefixedLake, tmp_path: Path, db: Connection[Any], source: str
) -> None:
    path = bronze_rows_map(tmp_path, source)
    out = tmp_path / "out"
    first = verify(
        ["--features", str(path)],
        out,
        make_source(source),
        lambda: lake,
        connect_postgres,
    )
    assert first.exit_code == 0, first.output
    table = sql.Identifier("bronze", f"{source}__rows")
    db.execute(
        sql.SQL("UPDATE {} SET run_id = 'OTHER' WHERE partition_key = %s").format(
            table
        ),
        ("2026-11-03",),
    )
    db.execute(
        sql.SQL("DELETE FROM {} WHERE partition_key = %s AND record_no = 1").format(
            table
        ),
        ("2026-11-04",),
    )
    with prefixed_parquet(lake) as store:
        item = BronzeTableItem(
            id=f"bronze.{source}.rows",
            kind="bronze_table",
            source=source,
            dataset="rows",
        )
        reasons = audit_parquet(db, store, item, {"2026-11-03", "2026-11-04"})
    assert len(reasons) == len(["2026-11-03", "2026-11-04"])
    assert reasons[0].startswith(f"latest parquet bronze/{source}/rows/2026-11-03/")
    assert reasons[0].endswith(", the table holds run OTHER")
    assert reasons[1].startswith(f"latest parquet bronze/{source}/rows/2026-11-04/")
    assert "3 row(s)" in reasons[1]
    assert "2 row(s)" in reasons[1]


def test_bronze_item_without_a_parquet_store_fails(tmp_path: Path) -> None:
    context = Context(
        build_cli(load=lambda: Registry(sources={})),
        Registry(),
        no_lake,
        connect_postgres,
    )
    with pytest.raises(click.UsageError, match="no bronze Parquet store"):
        context.parquet()


def test_loaded_keys_come_from_the_items_own_parquet_loads() -> None:
    fake = make_source("fake")
    registry = Registry(sources={fake.name: fake})
    item = BronzeTableItem(
        id="bronze.fake.rows",
        kind="bronze_table",
        source="fake",
        dataset="rows",
        run=(
            "foz ingest fake rows --since 2026-11-01",
            "foz load fake rows --since 2026-11-03 --until 2026-11-04",
            "foz load fake rows --since=2026-11-06",
            "foz load fake rows --since 2026-11-08 --no-parquet",
            "foz load fake files --since 2026-11-09",
        ),
    )
    assert loaded_keys(item, registry) == {"2026-11-03", "2026-11-04", "2026-11-06"}
    missing = item.model_copy(update={"source": "nope"})
    assert loaded_keys(missing, registry) == set()
