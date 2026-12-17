"""Tests for ``foz transform --target lake``: dbt on DuckDB over bronze Parquet.

The unit tests drive the command with a fake dbt runner. The integration tests
write bronze Parquet files to the local MinIO, run the real dbt against a copy
of the project that holds two smoke models, and read what dbt built from a
DuckDB file.
"""

import shutil
from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from click.testing import CliRunner
from fake_source.lake import PrefixedLake, minio_settings
from foz_bronze.ddl import table_name
from foz_bronze.parquet import BronzeParquet, dataset_path
from foz_cli.transform import (
    QUIET_ENV,
    dbt_arguments,
    lake_environment,
    transform_command,
)
from foz_common.settings import Settings
from foz_common.types import Partition
from foz_ingest.registry import Registry, load_registry
from psycopg import Connection

REPO = Path(__file__).resolve().parents[3]
PROJECT = REPO / "transform"
EXIT_USAGE = 2
SPILL_DIRECTORY = "/srv/spill/foz"
LOADED_AT = datetime(2026, 12, 1, 3, 0, tzinfo=UTC)
SOURCE = "pncp"
DATASET = "procurements"
TABLE = "pncp__procurements"
EMPTY_TABLE = "cgu_sanctions__ceis"
SMOKE = """{{ config(materialized='table') }}
select partition_key, run_id, count(*) as records, min(record_no) as first_record,
    string_agg(payload, ',' order by record_no) as payloads
from {{ source('bronze', 'pncp__procurements') }}
group by partition_key, run_id
"""
SMOKE_EMPTY = """{{ config(materialized='table') }}
select count(*) as records from {{ source('bronze', 'cgu_sanctions__ceis') }}
"""
LAKE_ARGUMENTS = ("--project-dir", str(PROJECT), "--target", "lake")


class FakeDbt:
    def __init__(self, code: int = 0) -> None:
        self.code = code
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, arguments: Sequence[str], environment: Mapping[str, str]) -> int:
        self.calls.append((list(arguments), dict(environment)))
        return self.code


def lake_settings(**overrides: str) -> Settings:
    values = {
        "lake_endpoint_url": "http://minio.local:9000",
        "lake_bucket": "bucket",
        "lake_region": "eu-west-1",
        "lake_access_key": "key-id",
        "lake_secret_key": "key-secret",
        "lake_duckdb_memory_limit": "512MB",
        "lake_duckdb_threads": "3",
        "lake_duckdb_extension_directory": "/opt/duckdb-extensions",
        "lake_duckdb_temp_directory": SPILL_DIRECTORY,
        **overrides,
    }
    return Settings.model_validate(values)


class LakeTouchedPostgresError(AssertionError):
    pass


def never_registered() -> Registry:
    raise LakeTouchedPostgresError


def never_connected(url: str) -> Connection[Any]:
    raise LakeTouchedPostgresError(url)


def lake_command(
    runner: FakeDbt, settings: Callable[[], Settings] = lake_settings
) -> Any:
    return transform_command(runner, settings, never_registered, never_connected)


def test_lake_environment_maps_the_lake_settings() -> None:
    environment = lake_environment(lake_settings())
    assert environment == {
        "FOZ_DBT_LAKE_ENDPOINT": "minio.local:9000",
        "FOZ_DBT_LAKE_USE_SSL": "false",
        "FOZ_DBT_LAKE_URL_STYLE": "path",
        "FOZ_DBT_LAKE_ACCESS_KEY": "key-id",
        "FOZ_DBT_LAKE_SECRET_KEY": "key-secret",
        "FOZ_DBT_LAKE_REGION": "eu-west-1",
        "FOZ_DBT_LAKE_BUCKET": "bucket",
        "FOZ_DBT_LAKE_MEMORY_LIMIT": "512MB",
        "FOZ_DBT_LAKE_THREADS": "3",
        "FOZ_DBT_LAKE_TEMP_DIRECTORY": SPILL_DIRECTORY,
        "FOZ_DBT_LAKE_EXTENSION_DIRECTORY": "/opt/duckdb-extensions",
        **QUIET_ENV,
    }


def test_lake_environment_uses_ssl_for_https_and_s3_defaults_without_endpoint() -> None:
    secure = lake_environment(lake_settings(lake_endpoint_url="https://s3.example:443"))
    assert (secure["FOZ_DBT_LAKE_ENDPOINT"], secure["FOZ_DBT_LAKE_USE_SSL"]) == (
        "s3.example:443",
        "true",
    )
    aws = lake_environment(lake_settings(lake_endpoint_url="", lake_region="sa-east-1"))
    assert aws["FOZ_DBT_LAKE_ENDPOINT"] == "s3.amazonaws.com"
    assert aws["FOZ_DBT_LAKE_URL_STYLE"] == "vhost"
    assert aws["FOZ_DBT_LAKE_USE_SSL"] == "true"


def test_lake_environment_leaves_the_extension_directory_empty_when_unset() -> None:
    environment = lake_environment(lake_settings(lake_duckdb_extension_directory=""))
    assert environment["FOZ_DBT_LAKE_EXTENSION_DIRECTORY"] == ""


@pytest.mark.parametrize(
    "endpoint",
    [
        "ftp://minio.local",
        "minio.local:9000",
        "http://minio.local:9000/path",
        "http://user:pass@minio.local",
        "http://minio.local:9000?x=1",
        "http://minio.local:9000#frag",
    ],
)
def test_lake_environment_rejects_bad_endpoints(endpoint: str) -> None:
    with pytest.raises(Exception, match="FOZ_LAKE_ENDPOINT_URL"):
        lake_environment(lake_settings(lake_endpoint_url=endpoint))


def test_lake_environment_requires_both_keys() -> None:
    for missing in ("lake_access_key", "lake_secret_key"):
        settings = lake_settings().model_copy(update={missing: None})
        with pytest.raises(Exception, match="FOZ_LAKE_ACCESS_KEY"):
            lake_environment(settings)


def test_arguments_name_the_lake_target_only_when_asked() -> None:
    lake = dbt_arguments(PROJECT, False, ("a",), "lake")
    assert lake[-4:] == ["--target", "lake", "--select", "a"]
    assert "--target" not in dbt_arguments(PROJECT, False, ())


def test_command_runs_dbt_on_the_lake_without_postgres() -> None:
    fake = FakeDbt()
    result = CliRunner().invoke(lake_command(fake), [*LAKE_ARGUMENTS, "--select", "x"])
    assert result.exit_code == 0, result.output
    ((arguments, environment),) = fake.calls
    assert arguments == dbt_arguments(PROJECT, False, ("x",), "lake")
    assert environment["FOZ_DBT_LAKE_BUCKET"] == "bucket"
    assert "FOZ_DBT_HOST" not in environment


def test_command_refuses_a_lake_without_keys() -> None:
    fake = FakeDbt()
    command = lake_command(
        fake, lambda: lake_settings().model_copy(update={"lake_access_key": None})
    )
    result = CliRunner().invoke(command, LAKE_ARGUMENTS)
    assert result.exit_code == EXIT_USAGE
    assert "FOZ_LAKE_ACCESS_KEY" in result.output
    assert not fake.calls


def test_command_refuses_an_unknown_target() -> None:
    result = CliRunner().invoke(
        lake_command(FakeDbt()), ["--project-dir", str(PROJECT), "--target", "x"]
    )
    assert result.exit_code == EXIT_USAGE


def test_lake_exit_code_is_the_dbt_code() -> None:
    result = CliRunner().invoke(lake_command(FakeDbt(code=2)), LAKE_ARGUMENTS)
    assert result.exit_code == EXIT_USAGE


def test_default_target_still_reads_the_postgres_url() -> None:
    fake = FakeDbt()
    command = transform_command(
        fake,
        lambda: Settings.model_validate({"database_url": "postgresql://u@db/x"}),
        lambda: Registry(sources={}),
        never_connected,
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 0, result.output
    ((arguments, environment),) = fake.calls
    assert "--target" not in arguments
    assert environment["FOZ_DBT_DBNAME"] == "x"


def test_every_bronze_source_points_at_a_registered_dataset_folder() -> None:
    document = yaml.safe_load((PROJECT / "models" / "sources.yml").read_text())
    (bronze,) = (s for s in document["sources"] if s["name"] == "bronze")
    declared = {table["name"]: table["meta"]["lake_path"] for table in bronze["tables"]}
    registry = load_registry()
    expected = {
        table_name(source.name, dataset.name): dataset_path(source.name, dataset.name)
        for source in registry.sources.values()
        for dataset in source.datasets
    }
    assert declared == expected


@pytest.fixture
def project(tmp_path: Path) -> Path:
    copy = tmp_path / "transform"
    shutil.copytree(PROJECT, copy, ignore=shutil.ignore_patterns("target", "logs"))
    (copy / "models" / "lake_smoke.sql").write_text(SMOKE)
    (copy / "models" / "lake_smoke_empty.sql").write_text(SMOKE_EMPTY)
    return copy


@pytest.fixture
def lake_run(
    project: Path,
    lake: PrefixedLake,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[Callable[..., int]]:
    settings = minio_settings(monkeypatch)
    database = tmp_path / "lake.duckdb"
    monkeypatch.setenv("FOZ_DBT_LAKE_PREFIX", lake.prefix)
    monkeypatch.setenv("FOZ_DBT_LAKE_PATH", str(database))

    def run(extension_directory: str | None = None) -> int:
        chosen = settings
        if extension_directory is not None:
            chosen = settings.model_copy(
                update={"lake_duckdb_extension_directory": extension_directory}
            )
        result = CliRunner().invoke(
            transform_command(settings=lambda: chosen),
            ["--project-dir", str(project), "--target", "lake", "--select", "lake_*"],
        )
        return result.exit_code

    yield run


def write_run(
    parquet: BronzeParquet, key: str, run_id: str, payloads: Sequence[str]
) -> None:
    partition = Partition(SOURCE, DATASET, key)
    with parquet.writer(partition, run_id, LOADED_AT) as writer:
        for number, payload in enumerate(payloads, start=1):
            writer.add(number, payload, f"{run_id}-{payload}")
        writer.write()


def built(path: Path, query: str) -> list[tuple[Any, ...]]:
    connection = duckdb.connect(str(path), read_only=True)
    try:
        return connection.execute(query).fetchall()
    finally:
        connection.close()


def test_lake_target_reads_only_the_latest_run_of_each_partition(
    parquet: BronzeParquet, lake_run: Callable[..., int], tmp_path: Path
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}', '{"a":2}'])
    write_run(parquet, "2026-12-01", "RUN0003", ['{"a":3}'])
    write_run(parquet, "2026-12-01", "RUN0002", ['{"a":9}', '{"a":9}', '{"a":9}'])
    write_run(parquet, "2026-12-02", "RUN0001", ['{"b":1}', '{"b":2}'])
    assert lake_run() == 0
    rows = built(
        tmp_path / "lake.duckdb",
        "SELECT partition_key, run_id, records, payloads FROM lake_smoke "
        "ORDER BY partition_key",
    )
    assert rows == [
        ("2026-12-01", "RUN0003", 1, '{"a":3}'),
        ("2026-12-02", "RUN0001", 2, '{"b":1},{"b":2}'),
    ]


def test_lake_target_exposes_the_bronze_columns_and_empty_sources(
    parquet: BronzeParquet, lake_run: Callable[..., int], tmp_path: Path
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    assert lake_run() == 0
    database = tmp_path / "lake.duckdb"
    assert built(database, "SELECT records FROM lake_smoke_empty") == [(0,)]
    connection = duckdb.connect(str(database), read_only=True)
    try:
        described = connection.execute(
            "SELECT column_name FROM duckdb_columns() "
            "WHERE schema_name = 'bronze' AND table_name = $1 ORDER BY column_index",
            [EMPTY_TABLE],
        ).fetchall()
    finally:
        connection.close()
    assert [name for (name,) in described] == [
        "partition_key",
        "run_id",
        "loaded_at",
        "record_no",
        "payload",
        "payload_hash",
    ]


def test_lake_target_does_not_install_extensions(
    parquet: BronzeParquet, lake_run: Callable[..., int], tmp_path: Path
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    empty = tmp_path / "no-extensions"
    empty.mkdir()
    assert lake_run(str(empty)) != 0
    assert not any(empty.rglob("*.duckdb_extension"))
