"""Shared helpers for the tests that build one fixture on Postgres and the lake.

A bronze fixture (transform/tests/fixtures/<source>_bronze.ndjson, synthetic)
is loaded into the bronze tables of a throwaway Postgres database and, as
bronze Parquet, into the local MinIO; ``foz transform`` then builds it on
either target. Values are normalized so both engines print them the same way:
timestamps as UTC instants, numerics as text with ten decimals.
"""

import hashlib
import json
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest
from click.testing import CliRunner
from foz_bronze.ddl import ensure_table, table_identifier
from foz_bronze.parquet import BronzeParquet
from foz_cli.transform import transform_command
from foz_common.settings import Settings
from foz_common.types import Partition
from foz_ingest.registry import Registry
from psycopg import Connection, sql

from fake_source.database import connect_postgres, database_url
from fake_source.lake import PrefixedLake, minio_settings

REPO = Path(__file__).resolve().parents[3]
PROJECT = REPO / "transform"
FIXTURES = PROJECT / "tests" / "fixtures"
RUN_ID = "RUN00000001"
LOADED_AT = datetime(2026, 12, 7, 3, 0, tzinfo=UTC)
SCALE = 10

Rows = list[tuple[Any, ...]]
Tables = dict[str, dict[str, list[str]]]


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


def load_fixture(case: ParityCase) -> Tables:
    tables: Tables = {}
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


def load_postgres(connection: Connection[Any], tables: Tables) -> None:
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


def load_lake(parquet: BronzeParquet, tables: Tables) -> None:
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


@contextmanager
def scratch_database_url() -> Generator[str]:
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


def empty_registry() -> Registry:
    return Registry(sources={})


def build_postgres(url: str, select: str) -> None:
    settings = Settings.model_validate({"database_url": url})
    command = transform_command(settings=lambda: settings, registry=empty_registry)
    result = CliRunner().invoke(
        command, ["--project-dir", str(PROJECT), "--select", select]
    )
    assert result.exit_code == 0, result.output


def build_lake(
    lake: PrefixedLake,
    database: Path,
    select: str,
    monkeypatch: pytest.MonkeyPatch,
    project: Path = PROJECT,
) -> int:
    settings = minio_settings(monkeypatch).model_copy(
        update={"lake_duckdb_path": str(database)}
    )
    monkeypatch.setenv("FOZ_DBT_LAKE_PREFIX", lake.prefix.rstrip("/"))
    monkeypatch.setenv("FOZ_DBT_LAKE_ALLOW_EMPTY", "true")
    command = transform_command(settings=lambda: settings)
    result = CliRunner().invoke(
        command,
        ["--project-dir", str(project), "--target", "lake", "--select", select],
    )
    return result.exit_code
