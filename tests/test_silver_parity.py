"""Prove a source's silver models build to the same rows on Postgres and the lake.

One bronze fixture (transform/tests/fixtures/<source>_bronze.ndjson, synthetic)
is loaded into the bronze tables of a throwaway Postgres database and, as bronze
Parquet, into the local MinIO. ``foz transform`` then builds the source's silver
models twice: on Postgres, and on the lake target, which writes each model as
an external Parquet file under the run's ``silver/_runs/<run_id>/`` prefix and
publishes the run once every test passed. The test resolves each model's file
through the published release (``foz_lake.silver_key``), reads it back and
compares, per model, the row count and a hash of every
column, with values normalized so both engines print them the same way:
timestamps as UTC instants, numerics as text with ten decimals.

A new source adds one ``ParityCase`` to ``fake_source.parity`` and its fixture
file; nothing else changes.

A second test proves publication is gated on the tests: a project copy with a
deliberately failing test leaves the published release where it was, and the
next passing run moves it.
"""

import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
from fake_source.lake import (
    PrefixedLake,
    connect_minio,
    minio_settings,
    prefixed_parquet,
)
from fake_source.parity import (
    CASES,
    PROJECT,
    ParityCase,
    Rows,
    build_lake,
    build_postgres,
    column_hashes,
    load_fixture,
    load_lake,
    load_postgres,
    normalized,
    scratch_database_url,
)
from foz_bronze.parquet import BronzeParquet
from foz_lake import LakeClient, SilverRelease, current_silver, silver_key
from psycopg import Connection, sql

SILVER = "silver"


@pytest.fixture
def scratch_database() -> Iterator[str]:
    with scratch_database_url() as url:
        yield url


@pytest.fixture
def lake() -> PrefixedLake:
    with pytest.MonkeyPatch.context() as patch:
        client: LakeClient = connect_minio(minio_settings(patch))
    return PrefixedLake(client)


def silver_models(connection: Connection[Any], source: str) -> list[str]:
    found = connection.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = %s AND table_name LIKE %s ORDER BY table_name",
        (SILVER, f"{source}\\_\\_%"),
    ).fetchall()
    return [str(name) for (name,) in found]


def postgres_rows(connection: Connection[Any], model: str) -> tuple[list[str], Rows]:
    cursor = connection.execute(
        sql.SQL("SELECT * FROM {}").format(sql.Identifier(SILVER, model))
    )
    columns = [column.name for column in cursor.description or []]
    return columns, cursor.fetchall()


def lake_rows(
    parquet: BronzeParquet, lake: PrefixedLake, case: ParityCase, model: str
) -> tuple[list[str], Rows]:
    dataset = model.removeprefix(f"{case.source}__")
    url = parquet.url(silver_key(lake, case.source, dataset))
    cursor = parquet.connection.execute("SELECT * FROM read_parquet($1)", [url])
    columns = [str(column[0]) for column in cursor.description]
    return columns, cursor.fetchall()


@pytest.mark.parametrize("case", CASES, ids=lambda case: case.source)
def test_silver_models_match_on_postgres_and_the_lake(
    case: ParityCase,
    scratch_database: str,
    lake: PrefixedLake,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tables = load_fixture(case)
    with (
        prefixed_parquet(lake) as parquet,
        psycopg.connect(scratch_database, autocommit=True) as connection,
    ):
        load_postgres(connection, tables)
        load_lake(parquet, tables)
        build_postgres(scratch_database, case.select)
        assert build_lake(lake, tmp_path / "lake.duckdb", case.select, monkeypatch) == 0
        models = silver_models(connection, case.source)
        assert models
        release = current_silver(lake)
        assert release is not None
        assert release.files == {
            f"{case.source}/{dataset}": (
                f"{SILVER}/_runs/{release.run_id}/{case.source}/{dataset}.parquet"
            )
            for dataset in (model.removeprefix(f"{case.source}__") for model in models)
        }
        assert not lake.list(f"{SILVER}/{case.source}/")
        for model in models:
            columns, expected = postgres_rows(connection, model)
            found_columns, found = lake_rows(parquet, lake, case, model)
            assert expected, f"{model} is empty on Postgres"
            assert found_columns == columns, model
            assert len(found) == len(expected), model
            assert column_hashes(found_columns, found) == column_hashes(
                columns, expected
            ), model
            assert normalized(found) == normalized(expected), model


FAILING_TEST = """select procurement_id from {{ ref('pncp__procurements') }}
"""


def published(lake: PrefixedLake) -> SilverRelease:
    release = current_silver(lake)
    assert release is not None
    return release


def test_a_failing_test_keeps_the_published_release(
    lake: PrefixedLake, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = CASES[0]
    failing = tmp_path / "failing"
    shutil.copytree(PROJECT, failing, ignore=shutil.ignore_patterns("target", "logs"))
    (failing / "tests" / "fails_on_purpose.sql").write_text(FAILING_TEST)
    database = tmp_path / "lake.duckdb"
    with prefixed_parquet(lake) as parquet:
        load_lake(parquet, load_fixture(case))
    assert current_silver(lake) is None
    assert build_lake(lake, database, case.select, monkeypatch) == 0
    first = published(lake)
    assert first.files
    assert build_lake(lake, database, case.select, monkeypatch, failing) != 0
    assert published(lake) == first
    assert lake.list(f"{SILVER}/_published/") == [
        f"{SILVER}/_published/{first.publish_id}.json"
    ]
    assert build_lake(lake, database, case.select, monkeypatch) == 0
    second = published(lake)
    assert second.publish_id > first.publish_id
    assert second.run_id not in {first.run_id, first.publish_id}
    assert set(second.files) == set(first.files)
    assert all(f"/_runs/{second.run_id}/" in key for key in second.files.values())
    for key in first.files.values():
        assert lake.list(key) == [key]
