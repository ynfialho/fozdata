"""Tests for ``lume load`` with the fake source on MinIO and Postgres."""

import json
from typing import Any

from click.testing import CliRunner, Result
from fake_source import CsvFileDataset, FakeSource, RowsDataset
from fake_source.clock import FakeClock
from fake_source.database import connect_postgres
from fake_source.lake import PrefixedLake
from lume_bronze.ddl import table_identifier
from lume_bronze.loader import connect
from lume_cli.main import build_cli
from lume_ingest.contract import Source
from lume_ingest.registry import Registry
from lume_ingest.runner import RunnerConfig
from psycopg import Connection, sql

DAY = "2026-11-03"
NEXT_DAY = "2026-11-04"
EXIT_USAGE = 2
EXIT_UNHEALTHY = 1
ROWS = 4
DOWN = "postgresql://nobody@127.0.0.1:1/none?connect_timeout=2"


def invoke(
    lake: PrefixedLake, clock: FakeClock, source: Source, args: list[str]
) -> Result:
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )
    cli = build_cli(
        load=lambda: Registry(sources={source.name: source}),
        lake_factory=lambda: lake,
        config=config,
        connection_factory=connect_postgres,
    )
    return CliRunner().invoke(cli, args)


def lines(result: Result) -> list[dict[str, Any]]:
    return [json.loads(line) for line in result.stdout.splitlines() if line]


def stored(db: Connection[Any], source: str, dataset: str) -> int:
    query = table_identifier(source, dataset)
    row = db.execute(sql.SQL("SELECT count(*) FROM {}").format(query)).fetchone()
    assert row is not None
    return int(row[0])


def make(name: str, rows: int = ROWS) -> FakeSource:
    return FakeSource(
        name,
        (
            RowsDataset("rows", source=name, rows=rows),
            CsvFileDataset("files", source=name),
        ),
    )


def test_load_after_ingest_loads_each_partition_and_is_idempotent(
    lake: PrefixedLake, clock: FakeClock, db: Connection[Any], source: str
) -> None:
    fake = make(source)
    ingest = invoke(
        lake, clock, fake, ["ingest", source, "--since", DAY, "--until", NEXT_DAY]
    )
    assert ingest.exit_code == 0, ingest.output
    args = ["load", source, "rows", "--since", DAY, "--until", NEXT_DAY]
    for _ in range(2):
        result = invoke(lake, clock, fake, args)
        assert result.exit_code == 0, result.output
        logged = lines(result)
        assert [(line["partition"], line["status"]) for line in logged] == [
            (DAY, "loaded"),
            (NEXT_DAY, "loaded"),
        ]
        assert {line["records"] for line in logged} == {ROWS}
        assert {line["dropped_duplicates"] for line in logged} == {0}
        assert stored(db, source, "rows") == 2 * ROWS


def test_load_of_a_file_dataset_parses_the_original_file(
    lake: PrefixedLake, clock: FakeClock, db: Connection[Any], source: str
) -> None:
    fake = make(source)
    invoke(lake, clock, fake, ["ingest", source, "files", "--since", DAY])
    result = invoke(lake, clock, fake, ["load", source, "files", "--since", DAY])
    assert result.exit_code == 0, result.output
    assert stored(db, source, "files") == ROWS


def test_load_of_an_uningested_partition_is_skipped_and_exits_zero(
    lake: PrefixedLake, clock: FakeClock, db: Connection[Any], source: str
) -> None:
    result = invoke(lake, clock, make(source), ["load", source, "rows", "--since", DAY])
    assert result.exit_code == 0, result.output
    assert [line["status"] for line in lines(result)] == ["skipped"]


def test_load_failure_exits_non_zero(
    lake: PrefixedLake, clock: FakeClock, db: Connection[Any], source: str
) -> None:
    fake = make(source)
    invoke(lake, clock, fake, ["ingest", source, "files", "--since", DAY])
    db.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    db.execute(
        sql.SQL("CREATE TABLE {} (partition_key text NOT NULL)").format(
            table_identifier(source, "files")
        )
    )
    result = invoke(lake, clock, fake, ["load", source, "files", "--since", DAY])
    assert result.exit_code == EXIT_UNHEALTHY
    assert [line["status"] for line in lines(result)] == ["failed"]


def test_load_rejects_unknown_dataset_and_reversed_range(
    lake: PrefixedLake, clock: FakeClock, source: str
) -> None:
    fake = make(source)
    unknown = invoke(lake, clock, fake, ["load", source, "nope", "--since", DAY])
    assert unknown.exit_code == EXIT_USAGE
    assert "no datasets" in unknown.output
    reversed_range = invoke(
        lake,
        clock,
        fake,
        ["load", source, "rows", "--since", NEXT_DAY, "--until", DAY],
    )
    assert reversed_range.exit_code == EXIT_USAGE
    assert "--until must not be before --since" in reversed_range.output


def test_load_with_postgres_down_exits_with_a_one_line_error(
    lake: PrefixedLake, clock: FakeClock, source: str
) -> None:
    cli = build_cli(
        load=lambda: Registry(sources={source: make(source)}),
        lake_factory=lambda: lake,
        connection_factory=lambda: connect(DOWN),
    )
    result = CliRunner().invoke(cli, ["load", source, "rows", "--since", DAY])
    assert result.exit_code == EXIT_UNHEALTHY
    assert result.output.startswith("Error: cannot connect to Postgres:")
    assert len(result.output.strip().splitlines()) == 1
    assert "Traceback" not in result.output
