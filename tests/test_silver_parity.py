"""Prove a source's silver models build to the same rows on Postgres and the lake.

One bronze fixture (transform/tests/fixtures/<source>_bronze.ndjson, synthetic)
is loaded into the bronze tables of a throwaway Postgres database and, as bronze
Parquet, into the local MinIO. ``foz transform`` then builds the source's silver
models twice: on Postgres, and on the lake target, which writes each model as
an external Parquet file under ``silver/<source>/`` of the bucket. The test reads
the Parquet files back and compares, per model, the row count and a hash of every
column, with values normalized so both engines print them the same way:
timestamps as UTC instants, numerics as text with ten decimals.

A new source adds one ``ParityCase`` and its fixture file; nothing else changes.
"""

import hashlib
import json
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import psycopg
import pytest
from click.testing import CliRunner
from fake_source.database import connect_postgres, database_url
from fake_source.lake import (
    PrefixedLake,
    connect_minio,
    minio_settings,
    prefixed_parquet,
)
from foz_bronze.ddl import ensure_table, table_identifier
from foz_bronze.parquet import BronzeParquet
from foz_cli.transform import transform_command
from foz_common.settings import Settings
from foz_common.types import Partition
from foz_ingest.registry import Registry
from foz_lake import LakeClient
from psycopg import Connection, sql

REPO = Path(__file__).resolve().parents[1]
PROJECT = REPO / "transform"
FIXTURES = PROJECT / "tests" / "fixtures"
RUN_ID = "RUN00000001"
LOADED_AT = datetime(2026, 12, 7, 3, 0, tzinfo=UTC)
SCALE = 10
SILVER = "silver"


@dataclass(frozen=True)
class ParityCase:
    source: str
    select: str

    @property
    def fixture(self) -> Path:
        return FIXTURES / f"{self.source}_bronze.ndjson"


CASES = [
    ParityCase(source="pncp", select="silver.pncp"),
    ParityCase(source="receita_cnpj", select="silver.receita_cnpj"),
    ParityCase(source="cgu_sanctions", select="silver.cgu_sanctions"),
]
Rows = list[tuple[Any, ...]]


def load_fixture(case: ParityCase) -> dict[str, dict[str, list[str]]]:
    tables: dict[str, dict[str, list[str]]] = {}
    for line in case.fixture.read_text(encoding="utf-8").splitlines():
        row = json.loads(line)
        payload = row["payload"]
        if not isinstance(payload, str):
            payload = json.dumps(payload, ensure_ascii=False)
        tables.setdefault(row["table"], {}).setdefault(row["partition_key"], []).append(
            payload
        )
    return tables


def payload_hash(payload: str) -> str:
    return hashlib.sha256(payload.encode()).hexdigest()


def load_postgres(
    connection: Connection[Any], tables: dict[str, dict[str, list[str]]]
) -> None:
    for table, partitions in tables.items():
        source, dataset = table.split("__")
        ensure_table(connection, source, dataset)
        for key, payloads in partitions.items():
            for number, payload in enumerate(payloads, start=1):
                connection.execute(
                    sql.SQL(
                        "INSERT INTO {} (partition_key, run_id, schema_version, "
                        "loaded_at, record_no, payload, payload_hash) "
                        "VALUES (%s, %s, 1, %s, %s, %s::jsonb, %s)"
                    ).format(table_identifier(source, dataset)),
                    (
                        key,
                        RUN_ID,
                        LOADED_AT,
                        number,
                        payload,
                        payload_hash(payload),
                    ),
                )


def load_lake(parquet: BronzeParquet, tables: dict[str, dict[str, list[str]]]) -> None:
    for table, partitions in tables.items():
        source, dataset = table.split("__")
        for key, payloads in partitions.items():
            partition = Partition(source, dataset, key)
            with parquet.writer(partition, RUN_ID, LOADED_AT) as writer:
                for number, payload in enumerate(payloads, start=1):
                    writer.add(number, payload, payload_hash(payload))
                writer.write()


def normalize(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return f"{value:.{SCALE}f}"
    return str(value)


def normalized(rows: Rows) -> list[tuple[str | None, ...]]:
    cleaned = [tuple(normalize(value) for value in row) for row in rows]
    return sorted(cleaned, key=lambda row: tuple(value or "" for value in row))


def column_hashes(columns: list[str], rows: Rows) -> dict[str, str]:
    cleaned = normalized(rows)
    return {
        name: hashlib.sha256(
            json.dumps([row[index] for row in cleaned]).encode()
        ).hexdigest()
        for index, name in enumerate(columns)
    }


@pytest.fixture
def scratch_database() -> Iterator[str]:
    admin = connect_postgres()
    name = f"foz_parity_{uuid.uuid4().hex[:12]}"
    with admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        url = urlunsplit(urlsplit(database_url())._replace(path=f"/{name}"))
        try:
            yield url
        finally:
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture
def lake() -> PrefixedLake:
    with pytest.MonkeyPatch.context() as patch:
        client: LakeClient = connect_minio(minio_settings(patch))
    return PrefixedLake(client)


def build_postgres(url: str, select: str) -> None:
    settings = Settings.model_validate({"database_url": url})
    command = transform_command(settings=lambda: settings, registry=empty_registry)
    result = CliRunner().invoke(
        command, ["--project-dir", str(PROJECT), "--select", select]
    )
    assert result.exit_code == 0, result.output


def empty_registry() -> Registry:
    return Registry(sources={})


def build_lake(
    lake: PrefixedLake, database: Path, select: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = minio_settings(monkeypatch).model_copy(
        update={"lake_duckdb_path": str(database)}
    )
    monkeypatch.setenv("FOZ_DBT_LAKE_PREFIX", lake.prefix.rstrip("/"))
    monkeypatch.setenv("FOZ_DBT_LAKE_ALLOW_EMPTY", "true")
    command = transform_command(settings=lambda: settings)
    result = CliRunner().invoke(
        command,
        ["--project-dir", str(PROJECT), "--target", "lake", "--select", select],
    )
    assert result.exit_code == 0, result.output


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
    parquet: BronzeParquet, case: ParityCase, model: str
) -> tuple[list[str], Rows]:
    dataset = model.removeprefix(f"{case.source}__")
    url = parquet.url(f"{SILVER}/{case.source}/{dataset}.parquet")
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
        build_lake(lake, tmp_path / "lake.duckdb", case.select, monkeypatch)
        models = silver_models(connection, case.source)
        assert models
        written = set(lake.list(f"{SILVER}/{case.source}/"))
        assert written == {
            f"{SILVER}/{case.source}/{model.removeprefix(f'{case.source}__')}.parquet"
            for model in models
        }
        for model in models:
            columns, expected = postgres_rows(connection, model)
            found_columns, found = lake_rows(parquet, case, model)
            assert expected, f"{model} is empty on Postgres"
            assert found_columns == columns, model
            assert len(found) == len(expected), model
            assert column_hashes(found_columns, found) == column_hashes(
                columns, expected
            ), model
            assert normalized(found) == normalized(expected), model
