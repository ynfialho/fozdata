"""Tests for the ``gold_table`` verify kind against a scratch gold table."""

import uuid
from collections.abc import Iterator
from typing import Any

import click
import pytest
from fake_source.database import connect_postgres
from foz_cli.verify import gold_table
from foz_cli.verify.context import Context
from foz_cli.verify.schema import GoldTableItem
from foz_datasets.registry import DatasetRegistry, DatasetSpec
from foz_ingest.manifest import Lake
from foz_ingest.registry import Registry
from psycopg import Connection, sql
from pydantic import ValidationError

FIELDS = ("item_id", "label", "source_name", "source_record_id", "run_id")


@pytest.fixture
def table() -> Iterator[tuple[Connection[Any], str]]:
    connection = connect_postgres()
    name = f"v{uuid.uuid4().hex[:12]}"
    identifier = sql.Identifier("gold", name)
    with connection:
        connection.execute("create schema if not exists gold")
        connection.execute(
            sql.SQL(
                "create table {} (item_id text, label text, row_id bigint, "
                "updated_at timestamptz, deleted_at timestamptz)"
            ).format(identifier)
        )
        try:
            yield connection, name
        finally:
            connection.execute(sql.SQL("drop table {}").format(identifier))


def item(name: str, **expect: Any) -> GoldTableItem:
    return GoldTableItem.model_validate(
        {
            "id": "cli.publish.x",
            "kind": "gold_table",
            "dataset": name,
            "run": "foz publish x",
            "expect": expect,
        }
    )


def fill(connection: Connection[Any], name: str, rows: list[tuple[Any, ...]]) -> None:
    connection.cursor().executemany(
        sql.SQL(
            "insert into {} (item_id, label, row_id, updated_at, deleted_at) "
            "values (%s, %s, %s, now(), %s)"
        ).format(sql.Identifier("gold", name)),
        rows,
    )


def test_a_sound_table_passes(table: tuple[Connection[Any], str]) -> None:
    connection, name = table
    fill(connection, name, [("a", "x", 1, None), ("b", "y", 2, None)])

    found = gold_table.audit_table(
        connection, item(name, min_records=2, unique=["item_id"]), "gold", name
    )

    assert found == []


def test_misses_are_explained(table: tuple[Connection[Any], str]) -> None:
    connection, name = table
    fill(
        connection,
        name,
        [("a", None, 1, None), ("a", "y", 1, None), ("c", "z", None, "2026-12-01")],
    )
    expect = {"min_records": 3, "unique": ["item_id"], "not_null": ["label"]}

    found = gold_table.audit_table(connection, item(name, **expect), "gold", name)

    label = f"gold.{name}"
    assert found == [
        f"min_records: expected at least 3, got 2 ({label}, live rows)",
        f"unique row_id: 1 repeated row(s) ({label})",
        f"unique item_id: 1 repeated row(s) ({label})",
        f"not_null row_id: 1 row(s) null ({label})",
        f"not_null label: 1 row(s) null ({label})",
    ]


def test_missing_tables_and_columns_are_explained(
    table: tuple[Connection[Any], str],
) -> None:
    connection, name = table

    assert gold_table.audit_table(connection, item("nope"), "gold", "nope") == [
        "table gold.nope does not exist"
    ]
    assert gold_table.audit_table(
        connection, item(name, not_null=["ghost"]), "gold", name
    ) == [f"table gold.{name} has no columns ['ghost']"]


def test_run_accepts_only_gold_pipeline_commands() -> None:
    with pytest.raises(ValidationError, match="foz publish"):
        GoldTableItem.model_validate(
            {"id": "x", "kind": "gold_table", "dataset": "x", "run": "foz verify"}
        )


def spec(name: str) -> DatasetSpec:
    return DatasetSpec(
        name=name,
        table=f"gold.{name}",
        primary_key=("item_id",),
        fields=FIELDS,
        min_plan="free",
        sources=("fake",),
        license="test",
        attribution="test",
        redistributable=False,
    )


def no_lake() -> Lake:
    msg = "gold_table items never open the lake"
    raise AssertionError(msg)


def context(code: int = 0) -> Context:
    @click.group()
    def cli() -> None:
        pass

    @cli.command(name="publish")
    @click.argument("dataset")
    def publish(dataset: str) -> None:
        click.echo(dataset)
        raise SystemExit(code)

    return Context(cli, Registry(), no_lake, connect_postgres)


def test_check_runs_the_commands_then_audits(
    table: tuple[Connection[Any], str],
) -> None:
    connection, name = table
    fill(connection, name, [("a", "x", 1, None)])
    registry = DatasetRegistry([spec(name)])

    passed = gold_table.check(item(name), context(), lambda: registry)
    failed = gold_table.check(item(name), context(1), lambda: registry)
    unknown = gold_table.check(item("other"), context(), lambda: registry)

    assert passed.status == "pass"
    assert failed.reasons == ("`foz publish x` exited 1",)
    assert unknown.reasons == ("dataset 'other' is not in the gold registry",)
