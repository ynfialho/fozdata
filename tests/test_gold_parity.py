"""Prove gold candidates and their row_hash match on Postgres and the lake.

The bronze fixtures of every source are loaded into a throwaway Postgres
database and the local MinIO, and ``foz transform`` builds silver and gold on
both targets. On Postgres gold is the incremental table with row_id,
updated_at and deleted_at; on the lake each gold model is the full candidate
set, written as Parquet under ``gold/_runs/<run_id>/<dataset>.parquet`` and
published with the run's silver files. For every gold model the two targets
hold the same keys with the same row_hash, and the same other columns once
values are normalized. A second lake run over the same bronze keeps every
hash, so an unchanged row is never seen as changed, and every gold column type
falls in a kind row_hash has a canonical text for.

A lake run selecting only gold also rebuilds the silver gold reads, so the
published gold and its silver parents come from the same run.
"""

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pytest
from fake_source.gold_macros import gold_kind
from fake_source.lake import (
    PrefixedLake,
    connect_minio,
    minio_settings,
    prefixed_parquet,
)
from fake_source.parity import (
    CASES,
    Rows,
    build_lake,
    build_postgres,
    load_fixture,
    load_lake,
    load_postgres,
    normalized,
    scratch_database_url,
)
from foz_bronze.parquet import BronzeParquet
from foz_lake import LakeClient, current_silver, gold_key
from psycopg import Connection, sql

GOLD = "gold"
SELECT = "silver gold"
SYNC_COLUMNS = ("row_id", "updated_at", "deleted_at")
KEYS = {
    "company": ("cnpj",),
    "procurements": ("procurement_id",),
    "procurement_items": ("procurement_id", "item_no"),
    "awards": ("procurement_id", "item_no", "supplier_cnpj"),
    "contracts": ("contract_id",),
    "sanctions": ("sanction_id",),
    "supplier_totals": ("supplier_cnpj",),
    "agency_totals": ("buyer_cnpj",),
}
Hashes = dict[tuple[str | None, ...], str]


@pytest.fixture
def scratch_database() -> Iterator[str]:
    with scratch_database_url() as url:
        yield url


@pytest.fixture
def lake() -> PrefixedLake:
    with pytest.MonkeyPatch.context() as patch:
        client: LakeClient = connect_minio(minio_settings(patch))
    return PrefixedLake(client)


def postgres_rows(connection: Connection[Any], model: str) -> tuple[list[str], Rows]:
    cursor = connection.execute(
        sql.SQL("SELECT * FROM {} WHERE deleted_at IS NULL").format(
            sql.Identifier(GOLD, model)
        )
    )
    columns = [column.name for column in cursor.description or []]
    return columns, cursor.fetchall()


def lake_rows(
    parquet: BronzeParquet, lake: PrefixedLake, model: str
) -> tuple[list[str], Rows]:
    url = parquet.url(gold_key(lake, model))
    cursor = parquet.connection.execute("SELECT * FROM read_parquet($1)", [url])
    columns = [str(column[0]) for column in cursor.description]
    return columns, cursor.fetchall()


def without_sync(columns: list[str], rows: Rows) -> tuple[list[str], Rows]:
    kept = [index for index, name in enumerate(columns) if name not in SYNC_COLUMNS]
    return (
        [columns[index] for index in kept],
        [tuple(row[index] for index in kept) for row in rows],
    )


def postgres_types(connection: Connection[Any], model: str) -> list[str]:
    found = connection.execute(
        "SELECT data_type FROM information_schema.columns "
        "WHERE table_schema = %s AND table_name = %s",
        (GOLD, model),
    ).fetchall()
    return [str(name) for (name,) in found]


def lake_types(parquet: BronzeParquet, lake: PrefixedLake, model: str) -> list[str]:
    url = parquet.url(gold_key(lake, model))
    found = parquet.connection.execute(
        "SELECT column_type FROM (DESCRIBE SELECT * FROM read_parquet($1))", [url]
    ).fetchall()
    return [str(name) for (name,) in found]


def hashes(model: str, columns: list[str], rows: Rows) -> Hashes:
    found = normalized(rows)
    keys = [columns.index(name) for name in KEYS[model]]
    position = columns.index("row_hash")
    by_key: Hashes = {}
    for row in found:
        value = row[position]
        assert value is not None, model
        by_key[tuple(row[index] for index in keys)] = value
    assert len(by_key) == len(found), f"{model} repeats a key"
    return by_key


def test_gold_candidates_and_row_hash_match_on_postgres_and_the_lake(
    scratch_database: str,
    lake: PrefixedLake,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database = tmp_path / "lake.duckdb"
    with (
        prefixed_parquet(lake) as parquet,
        psycopg.connect(scratch_database, autocommit=True) as connection,
    ):
        for case in CASES:
            tables = load_fixture(case)
            load_postgres(connection, tables)
            load_lake(parquet, tables)
        build_postgres(scratch_database, SELECT)
        assert build_lake(lake, database, SELECT, monkeypatch) == 0
        with duckdb.connect(str(database), read_only=True) as built:
            assert not built.execute("SELECT * FROM duckdb_sequences()").fetchall()
        release = current_silver(lake)
        assert release is not None
        assert {
            name: key for name, key in release.files.items() if name.startswith("gold/")
        } == {
            f"{GOLD}/{model}": f"{GOLD}/_runs/{release.run_id}/{model}.parquet"
            for model in KEYS
        }
        assert all("/_runs/" in key for key in lake.list(f"{GOLD}/")), (
            "gold written outside a run prefix"
        )
        first: dict[str, Hashes] = {}
        for model in KEYS:
            columns, expected = without_sync(*postgres_rows(connection, model))
            found_columns, found = lake_rows(parquet, lake, model)
            assert expected, f"{model} is empty on Postgres"
            assert not set(SYNC_COLUMNS) & set(found_columns), model
            assert found_columns == columns, model
            first[model] = hashes(model, found_columns, found)
            assert first[model] == hashes(model, columns, expected), model
            assert normalized(found) == normalized(expected), model
            for type_name in [
                *postgres_types(connection, model),
                *lake_types(parquet, lake, model),
            ]:
                assert gold_kind(type_name), (model, type_name)
        assert build_lake(lake, database, SELECT, monkeypatch) == 0
        rerun = current_silver(lake)
        assert rerun is not None
        assert rerun.run_id != release.run_id
        for model in KEYS:
            assert hashes(model, *lake_rows(parquet, lake, model)) == first[model]


def test_a_gold_only_selection_rebuilds_the_silver_it_reads(
    lake: PrefixedLake, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = tmp_path / "lake.duckdb"
    with prefixed_parquet(lake) as parquet:
        for case in CASES:
            load_lake(parquet, load_fixture(case))
    assert build_lake(lake, database, "silver.pncp", monkeypatch) == 0
    silver_only = current_silver(lake)
    assert silver_only is not None
    assert build_lake(lake, database, GOLD, monkeypatch) == 0
    release = current_silver(lake)
    assert release is not None
    assert release.run_id != silver_only.run_id
    assert set(release.files) == {
        *(f"{GOLD}/{model}" for model in KEYS),
        *(name for name in release.files if not name.startswith(f"{GOLD}/")),
    }
    assert {name.split("/")[0] for name in release.files} == {
        GOLD,
        *(case.source for case in CASES),
    }
    stale = [
        name
        for name, key in release.files.items()
        if f"/_runs/{release.run_id}/" not in key
    ]
    assert stale == []
