"""Tests for ``lume transform`` and the gold tables the registry describes.

The unit tests drive the command with a fake dbt runner. The integration
test creates a throwaway database, fills its bronze tables with a sample of
the cassette records (tests/bronze_sample.ndjson), runs the real dbt build
twice and checks every registry dataset against the gold tables.
"""

import json
import uuid
from collections.abc import Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest
from click.testing import CliRunner
from fake_source.database import connect_postgres, database_url
from lume_bronze.ddl import ensure_table, table_identifier
from lume_cli.main import build_cli
from lume_cli.transform import (
    QUIET_ENV,
    dbt_arguments,
    dbt_environment,
    dbt_executable,
    default_project_dir,
    run_dbt,
    transform_command,
)
from lume_common.settings import Settings
from lume_datasets.registry import CURSOR_COLUMNS, DatasetSpec, load_registry
from lume_ingest.registry import Registry
from psycopg import Connection, sql

REPO = Path(__file__).resolve().parents[3]
PROJECT = REPO / "transform"
SAMPLE = Path(__file__).resolve().parent / "bronze_sample.ndjson"
DECODED_AT_SIGN = "s@cret"
URL = "postgresql://lume:s%40cret@db.local:6543/lake"
EXIT_USAGE = 2


class FakeDbt:
    def __init__(self, code: int = 0) -> None:
        self.code = code
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, arguments: Sequence[str], environment: Mapping[str, str]) -> int:
        self.calls.append((list(arguments), dict(environment)))
        return self.code


def settings_for(url: str) -> Settings:
    return Settings.model_validate({"database_url": url})


def test_environment_splits_the_database_url() -> None:
    environment = dbt_environment(URL)
    assert environment["LUME_DBT_HOST"] == "db.local"
    assert environment["LUME_DBT_PORT"] == "6543"
    assert environment["LUME_DBT_USER"] == "lume"
    assert environment["LUME_DBT_PASSWORD"] == DECODED_AT_SIGN
    assert environment["LUME_DBT_DBNAME"] == "lake"
    assert environment["DO_NOT_TRACK"] == "1"


def test_environment_defaults_the_port_and_password() -> None:
    environment = dbt_environment("postgres://lume@db.local/lake")
    assert environment["LUME_DBT_PORT"] == "5432"
    assert environment["LUME_DBT_PASSWORD"] == ""


@pytest.mark.parametrize(
    "url",
    [
        "mysql://lume@db.local/lake",
        "postgresql://lume@db.local/",
        "postgresql://db.local/lake",
        "postgresql:///lake",
    ],
)
def test_environment_rejects_other_urls(url: str) -> None:
    with pytest.raises(Exception, match="LUME_DATABASE_URL"):
        dbt_environment(url)


def test_project_dir_is_found_from_a_subfolder() -> None:
    assert default_project_dir(PROJECT / "models" / "gold") == PROJECT


def test_project_dir_is_required_outside_the_repository(tmp_path: Path) -> None:
    with pytest.raises(Exception, match="--project-dir"):
        default_project_dir(tmp_path)


def test_arguments_build_the_project() -> None:
    assert dbt_arguments(PROJECT, False, ()) == [
        "build",
        "--project-dir",
        str(PROJECT),
        "--profiles-dir",
        str(PROJECT),
    ]
    assert dbt_arguments(PROJECT, True, ("gold", "silver"))[-5:] == [
        "--full-refresh",
        "--select",
        "gold",
        "--select",
        "silver",
    ]


def test_dbt_is_installed_beside_python() -> None:
    assert Path(dbt_executable()).name == "dbt"


def test_command_runs_dbt_build_with_the_derived_environment() -> None:
    fake = FakeDbt()
    command = transform_command(fake, lambda: settings_for(URL))
    result = CliRunner().invoke(
        command, ["--project-dir", str(PROJECT), "--select", "gold"]
    )
    assert result.exit_code == 0, result.output
    ((arguments, environment),) = fake.calls
    assert arguments == dbt_arguments(PROJECT, False, ("gold",))
    assert environment["LUME_DBT_DBNAME"] == "lake"
    assert QUIET_ENV.items() <= environment.items()


def test_command_exits_with_the_dbt_code() -> None:
    command = transform_command(FakeDbt(code=1), lambda: settings_for(URL))
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 1


def test_command_refuses_a_bad_url() -> None:
    command = transform_command(FakeDbt(), lambda: settings_for("mysql://x@y/z"))
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == EXIT_USAGE
    assert "LUME_DATABASE_URL" in result.output


def test_lume_lists_the_transform_command() -> None:
    cli = build_cli(load=lambda: Registry(sources={}))
    result = CliRunner().invoke(cli, ["transform", "--help"])
    assert result.exit_code == 0
    assert "dbt build" in result.output


@pytest.fixture
def scratch_database() -> Iterator[str]:
    admin = connect_postgres()
    name = f"lume_t_{uuid.uuid4().hex[:12]}"
    with admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        parts = urlsplit(database_url())
        yield urlunsplit(parts._replace(path=f"/{name}"))
        admin.execute(
            sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
        )


def load_sample(connection: Connection[Any]) -> None:
    rows = [json.loads(line) for line in SAMPLE.read_text("utf-8").splitlines()]
    for number, row in enumerate(rows, start=1):
        source, dataset = row["table"].split("__")
        ensure_table(connection, source, dataset)
        connection.execute(
            sql.SQL(
                "INSERT INTO {} (partition_key, run_id, schema_version, record_no, "
                "payload, payload_hash) VALUES (%s, %s, 1, %s, %s::jsonb, %s)"
            ).format(table_identifier(source, dataset)),
            (row["partition_key"], "RUN1", number, json.dumps(row["payload"]), "h"),
        )


def columns(connection: Connection[Any], dataset: DatasetSpec) -> set[str]:
    rows = connection.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s",
        (dataset.schema_name, dataset.table_name),
    ).fetchall()
    return {str(name) for (name,) in rows}


def index_columns(connection: Connection[Any], dataset: DatasetSpec) -> list[list[str]]:
    rows = connection.execute(
        "SELECT array_agg(a.attname ORDER BY k.position) "
        "FROM pg_index i "
        "CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, position) "
        "JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum "
        "WHERE i.indrelid = %s::regclass GROUP BY i.indexrelid",
        (dataset.table,),
    ).fetchall()
    return [list(names) for (names,) in rows]


def updated_at(connection: Connection[Any], dataset: DatasetSpec) -> dict[int, Any]:
    rows = connection.execute(
        sql.SQL("SELECT row_id, updated_at FROM {}").format(
            sql.Identifier(dataset.schema_name, dataset.table_name)
        )
    ).fetchall()
    return {int(row_id): stamp for row_id, stamp in rows}


def build(url: str) -> None:
    command = transform_command(run_dbt, lambda: settings_for(url))
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 0, result.output


def test_gold_tables_match_the_registry_and_rebuild_without_changes(
    scratch_database: str,
) -> None:
    with psycopg.connect(scratch_database, autocommit=True) as connection:
        load_sample(connection)
        build(scratch_database)
        registry = load_registry()
        first = {dataset.name: updated_at(connection, dataset) for dataset in registry}
        for dataset in registry:
            assert dataset.license.strip(), dataset.name
            assert dataset.attribution.strip(), dataset.name
            assert isinstance(dataset.redistributable, bool), dataset.name
            found = columns(connection, dataset)
            assert found, f"{dataset.table} does not exist"
            assert set(dataset.fields) <= found, dataset.name
            assert set(CURSOR_COLUMNS) <= found, dataset.name
            indexes = index_columns(connection, dataset)
            assert list(CURSOR_COLUMNS) in indexes, dataset.name
            for key in dataset.entity_keys:
                assert any(index[0] == key.column for index in indexes), key
            assert first[dataset.name], f"{dataset.table} is empty"
        build(scratch_database)
        second = {dataset.name: updated_at(connection, dataset) for dataset in registry}
        assert second == first
        changed = publish_new_version(connection)
        build(scratch_database)
        procurements = registry.get("procurements")
        third = updated_at(connection, procurements)
        assert third.keys() == first["procurements"].keys()
        moved = [
            row for row, stamp in third.items() if stamp != first["procurements"][row]
        ]
        assert moved == [row_of(connection, changed)]


def publish_new_version(connection: Connection[Any]) -> str:
    table = table_identifier("pncp", "procurements")
    row = connection.execute(
        sql.SQL("SELECT payload FROM {} ORDER BY record_no LIMIT 1").format(table)
    ).fetchone()
    assert row is not None
    payload = dict(row[0])
    payload["objetoCompra"] = "a later version"
    connection.execute(
        sql.SQL(
            "INSERT INTO {} (partition_key, run_id, schema_version, record_no, "
            "payload, payload_hash) VALUES ('2099-01-01', 'RUN2', 1, 1, %s::jsonb, "
            "'h2')"
        ).format(table),
        (json.dumps(payload),),
    )
    return str(payload["numeroControlePNCP"])


def row_of(connection: Connection[Any], procurement_id: str) -> int:
    row = connection.execute(
        "SELECT row_id, object_description, run_id FROM gold.procurements "
        "WHERE procurement_id = %s",
        (procurement_id,),
    ).fetchone()
    assert row is not None
    assert row[1:] == ("a later version", "RUN2")
    return int(row[0])
