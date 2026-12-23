"""Tests for ``foz transform --target lake``: dbt on DuckDB over bronze Parquet.

The unit tests drive the command with a fake dbt runner. The integration tests
write bronze Parquet files to the local MinIO, run the real dbt against a copy
of the project that holds two smoke models, and read what dbt built from a
DuckDB file.
"""

import json
import os
import re
import shutil
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import click
import duckdb
import pytest
import yaml
from click.testing import CliRunner
from fake_source.lake import PrefixedLake, minio_settings
from foz_bronze.ddl import table_name
from foz_bronze.parquet import BronzeParquet, dataset_path
from foz_cli.transform import (
    QUIET_ENV,
    LakeTools,
    dbt_arguments,
    lake_environment,
    lake_prefix,
    lake_views_arguments,
    transform_command,
)
from foz_common.settings import Settings
from foz_common.types import Partition
from foz_ingest.registry import Registry, load_registry
from foz_lake import KeyExistsError, KeyNotFoundError, current_silver
from foz_lake.silver import ULID_DIGITS
from psycopg import Connection

REPO = Path(__file__).resolve().parents[3]
PROJECT = REPO / "transform"
EXIT_USAGE = 2
SPILL_DIRECTORY = "/srv/spill/foz"
MILLIS_SHIFT = 80
ULID_BASE = int(datetime.now(UTC).timestamp() * 1000) << MILLIS_SHIFT


def ulid_number(number: int) -> str:
    value = ULID_BASE | number
    return "".join(
        ULID_DIGITS[(value >> (5 * shift)) & 31] for shift in range(25, -1, -1)
    )


ULID_1 = ulid_number(1)
ULID_2 = ulid_number(2)
LOADED_AT = datetime(2026, 12, 1, 3, 0, tzinfo=UTC)
SOURCE = "pncp"
DATASET = "procurements"
TABLE = "pncp__procurements"
EMPTY_TABLE = "cgu_sanctions__ceis"
SMOKE = """{{ config(materialized='table', tags=['lake']) }}
select partition_key, run_id, count(*) as records, min(record_no) as first_record,
    string_agg(payload, ',' order by record_no) as payloads
from {{ source('bronze', 'pncp__procurements') }}
group by partition_key, run_id
"""
SMOKE_EMPTY = """{{ config(materialized='table', tags=['lake']) }}
select count(*) as records from {{ source('bronze', 'cgu_sanctions__ceis') }}
"""
LAKE_ARGUMENTS = ("--project-dir", str(PROJECT), "--target", "lake")
BRONZE_COLUMNS = [
    "partition_key",
    "run_id",
    "loaded_at",
    "record_no",
    "payload",
    "payload_hash",
]


class FakeDbt:
    def __init__(self, code: int = 0) -> None:
        self.code = code
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, arguments: Sequence[str], environment: Mapping[str, str]) -> int:
        self.calls.append((list(arguments), dict(environment)))
        return self.code


def node_line(name: str, resource_type: str, *fqn: str) -> str:
    document = {"name": name, "resource_type": resource_type, "fqn": ["fozdata", *fqn]}
    return json.dumps(document) + "\n"


class FakeLister:
    def __init__(self, output: str = "", code: int = 0, errors: str = "") -> None:
        output = output or node_line("lake_smoke", "model", "lake_smoke")
        self.output = output
        self.errors = errors
        self.code = code
        self.calls: list[list[str]] = []

    def __call__(
        self, arguments: Sequence[str], environment: Mapping[str, str]
    ) -> tuple[int, str, str]:
        self.calls.append(list(arguments))
        return self.code, self.output, self.errors


class MemoryLake:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_bytes(self, key: str, data: bytes) -> None:
        if key in self.objects and self.objects[key] != data:
            raise KeyExistsError(key)
        self.objects[key] = data

    def get_bytes(self, key: str) -> bytes:
        if key not in self.objects:
            raise KeyNotFoundError(key)
        return self.objects[key]

    def list(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))


class Ids:
    def __init__(self) -> None:
        self.count = 0

    def __call__(self) -> str:
        self.count += 1
        return ulid_number(self.count)


class WritingDbt(FakeDbt):
    def __init__(self, lake: MemoryLake, code: int = 0) -> None:
        super().__init__(code)
        self.lake = lake

    def __call__(self, arguments: Sequence[str], environment: Mapping[str, str]) -> int:
        if arguments[0] == "build":
            prefix = environment["FOZ_DBT_LAKE_PREFIX"]
            run_id = environment["FOZ_DBT_LAKE_RUN_ID"]
            self.lake.put_bytes(
                f"{prefix}silver/_runs/{run_id}/pncp/procurements.parquet", b"x"
            )
        return super().__call__(arguments, environment)


def lake_settings(**overrides: str | None) -> Settings:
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
    runner: FakeDbt,
    settings: Callable[[], Settings] = lake_settings,
    lister: FakeLister | None = None,
    lake: MemoryLake | None = None,
) -> Any:
    store = lake or MemoryLake()
    tools = LakeTools(lister or FakeLister(), lambda _: store, Ids())
    return transform_command(runner, settings, never_registered, never_connected, tools)


def test_lake_environment_maps_the_lake_settings(tmp_path: Path) -> None:
    database = str(tmp_path / "x" / "lake.duckdb")
    environment = lake_environment(
        lake_settings(lake_duckdb_path=database), PROJECT, "keys/lake"
    )
    assert environment == {
        "FOZ_DBT_LAKE_PATH": database,
        "FOZ_DBT_LAKE_PREFIX": "keys/lake/",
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
    secure = lake_environment(
        lake_settings(lake_endpoint_url="https://s3.example:443"), PROJECT
    )
    assert (secure["FOZ_DBT_LAKE_ENDPOINT"], secure["FOZ_DBT_LAKE_USE_SSL"]) == (
        "s3.example:443",
        "true",
    )
    aws = lake_environment(
        lake_settings(lake_endpoint_url="", lake_region="sa-east-1"), PROJECT
    )
    assert aws["FOZ_DBT_LAKE_ENDPOINT"] == "s3.amazonaws.com"
    assert aws["FOZ_DBT_LAKE_URL_STYLE"] == "vhost"
    assert aws["FOZ_DBT_LAKE_USE_SSL"] == "true"


def test_lake_environment_leaves_the_extension_directory_empty_when_unset() -> None:
    environment = lake_environment(
        lake_settings(lake_duckdb_extension_directory=""), PROJECT
    )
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
        lake_environment(lake_settings(lake_endpoint_url=endpoint), PROJECT)


def test_lake_environment_requires_both_keys() -> None:
    for missing in ("lake_access_key", "lake_secret_key"):
        settings = lake_settings().model_copy(update={missing: None})
        with pytest.raises(Exception, match="FOZ_LAKE_ACCESS_KEY"):
            lake_environment(settings, PROJECT)


def test_lake_environment_keeps_the_database_in_the_project_by_default(
    tmp_path: Path,
) -> None:
    environment = lake_environment(lake_settings(), tmp_path / "transform")
    expected = (tmp_path / "transform" / "target" / "lake.duckdb").resolve()
    assert environment["FOZ_DBT_LAKE_PATH"] == str(expected)
    assert expected.parent.is_dir()


@pytest.mark.parametrize("path", [":memory:", ":memory:other"])
def test_lake_environment_refuses_an_in_memory_database(path: str) -> None:
    with pytest.raises(click.UsageError, match="FOZ_LAKE_DUCKDB_PATH"):
        lake_environment(lake_settings(lake_duckdb_path=path), PROJECT)


def test_command_refuses_an_in_memory_database() -> None:
    fake = FakeDbt()
    command = lake_command(fake, lambda: lake_settings(lake_duckdb_path=":memory:"))
    result = CliRunner().invoke(command, LAKE_ARGUMENTS)
    assert result.exit_code == EXIT_USAGE
    assert not fake.calls


def test_lake_prefix_gets_a_trailing_slash() -> None:
    assert lake_prefix("") == ""
    assert lake_prefix("a/b") == "a/b/"
    assert lake_prefix("a.b-c_d/") == "a.b-c_d/"


@pytest.mark.parametrize(
    "prefix", ["/a", "a//b", "a/../b", "..", "a b", "a'b", "a;b", "a/b\\c", "é"]
)
def test_lake_prefix_rejects_unsafe_values(prefix: str) -> None:
    with pytest.raises(click.UsageError, match="FOZ_DBT_LAKE_PREFIX"):
        lake_prefix(prefix)


def test_arguments_name_the_lake_target_and_keep_to_lake_models() -> None:
    assert dbt_arguments(PROJECT, False, (), "lake")[-4:] == [
        "--target",
        "lake",
        "--select",
        "tag:lake",
    ]
    narrowed = dbt_arguments(PROJECT, False, ("a b", "+c"), "lake")
    assert narrowed[-6:] == [
        "--select",
        "tag:lake,a",
        "--select",
        "tag:lake,b",
        "--select",
        "tag:lake,+c",
    ]
    assert "--target" not in dbt_arguments(PROJECT, False, ())
    assert "tag:lake" not in dbt_arguments(PROJECT, False, ("a",))


def test_command_runs_dbt_on_the_lake_without_postgres() -> None:
    fake = FakeDbt()
    result = CliRunner().invoke(lake_command(fake), [*LAKE_ARGUMENTS, "--select", "x"])
    assert result.exit_code == 0, result.output
    (views, build) = fake.calls
    assert views[0] == lake_views_arguments(PROJECT)
    arguments, environment = build
    assert arguments == dbt_arguments(PROJECT, False, ("x",), "lake")
    assert environment["FOZ_DBT_LAKE_BUCKET"] == "bucket"
    assert environment["FOZ_DBT_LAKE_PREFIX"] == ""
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


def test_command_refuses_a_bad_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_DBT_LAKE_PREFIX", "a/../b")
    fake = FakeDbt()
    result = CliRunner().invoke(lake_command(fake), LAKE_ARGUMENTS)
    assert result.exit_code == EXIT_USAGE
    assert "FOZ_DBT_LAKE_PREFIX" in result.output
    assert not fake.calls


def test_command_passes_a_normalized_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_DBT_LAKE_PREFIX", "tests/run")
    fake = FakeDbt()
    CliRunner().invoke(lake_command(fake), LAKE_ARGUMENTS)
    environment = fake.calls[0][1]
    assert environment["FOZ_DBT_LAKE_PREFIX"] == "tests/run/"


def test_command_refuses_an_unknown_target() -> None:
    result = CliRunner().invoke(
        lake_command(FakeDbt()), ["--project-dir", str(PROJECT), "--target", "x"]
    )
    assert result.exit_code == EXIT_USAGE


def test_lake_exit_code_is_the_dbt_code() -> None:
    fake = FakeDbt(code=2)
    result = CliRunner().invoke(lake_command(fake), LAKE_ARGUMENTS)
    assert result.exit_code == EXIT_USAGE
    assert len(fake.calls) == 1


def test_a_selection_without_lake_models_fails_before_touching_the_lake() -> None:
    fake = FakeDbt()
    lister = FakeLister(output="\n")
    result = CliRunner().invoke(
        lake_command(fake, lister=lister), [*LAKE_ARGUMENTS, "--select", "gold"]
    )
    assert result.exit_code == 1
    assert "'gold'" in result.output
    assert "only models tagged lake run on the lake target" in result.output
    assert lister.calls[0][-2:] == ["--select", "tag:lake,gold"]
    assert not fake.calls


def test_a_plain_run_without_lake_models_only_creates_the_views() -> None:
    fake = FakeDbt()
    result = CliRunner().invoke(
        lake_command(fake, lister=FakeLister(output="\n")), LAKE_ARGUMENTS
    )
    assert result.exit_code == 0, result.output
    assert "no models tagged lake yet" in result.output
    assert [call[0][0] for call in fake.calls] == ["run-operation"]


def build_selectors(call: Sequence[str]) -> list[str]:
    return [call[index + 1] for index, word in enumerate(call) if word == "--select"]


def test_a_gold_selection_builds_its_lake_parents_in_the_same_run() -> None:
    fake = FakeDbt()
    lister = FakeLister(
        output=node_line("company", "model", "gold", "company")
        + node_line("not_null_company_cnpj", "test", "gold", "not_null_company_cnpj")
        + node_line("awards", "model", "gold", "awards")
        + node_line("pncp__awards", "model", "silver", "pncp", "pncp__awards")
    )
    result = CliRunner().invoke(
        lake_command(fake, lister=lister), [*LAKE_ARGUMENTS, "--select", "gold"]
    )
    assert result.exit_code == 0, result.output
    assert "--output-keys" in lister.calls[0]
    build = [call for call, _ in fake.calls if call[0] == "build"]
    assert build_selectors(build[0]) == [
        "tag:lake,gold",
        "tag:lake,+awards",
        "tag:lake,+company",
    ]


def test_a_full_lake_run_and_a_silver_selection_add_no_parents() -> None:
    for arguments, expected in (
        (LAKE_ARGUMENTS, ["tag:lake"]),
        ([*LAKE_ARGUMENTS, "--select", "silver"], ["tag:lake,silver"]),
    ):
        fake = FakeDbt()
        lister = FakeLister(
            output=node_line("company", "model", "gold", "company")
            if arguments == LAKE_ARGUMENTS
            else node_line("pncp__awards", "model", "silver", "pncp", "pncp__awards")
        )
        CliRunner().invoke(lake_command(fake, lister=lister), arguments)
        build = [call for call, _ in fake.calls if call[0] == "build"]
        assert build_selectors(build[0]) == expected


def test_an_unexpected_listing_stops_the_command() -> None:
    fake = FakeDbt()
    lister = FakeLister(output="lake_smoke\n")
    result = CliRunner().invoke(lake_command(fake, lister=lister), LAKE_ARGUMENTS)
    assert result.exit_code == 1
    assert "unexpected line: 'lake_smoke'" in result.output
    assert not fake.calls


def test_a_failing_listing_stops_the_command() -> None:
    fake = FakeDbt()
    lister = FakeLister(output="boom", code=2, errors="Compilation Error: bad")
    result = CliRunner().invoke(lake_command(fake, lister=lister), LAKE_ARGUMENTS)
    assert result.exit_code == 1
    assert "boom" in result.output
    assert "Compilation Error: bad" in result.output
    assert not fake.calls


def test_warnings_on_stderr_do_not_break_the_listing() -> None:
    fake = FakeDbt()
    lister = FakeLister(
        output=node_line("company", "model", "gold", "company"),
        errors="[WARNING]: Deprecated functionality\nnot json at all\n",
    )
    result = CliRunner().invoke(
        lake_command(fake, lister=lister), [*LAKE_ARGUMENTS, "--select", "gold"]
    )
    assert result.exit_code == 0, result.output
    build = [call for call, _ in fake.calls if call[0] == "build"]
    assert build_selectors(build[0]) == ["tag:lake,gold", "tag:lake,+company"]


def test_lake_build_runs_after_the_views_succeed() -> None:
    fake = FakeDbt()
    CliRunner().invoke(lake_command(fake), LAKE_ARGUMENTS)
    assert [call[0][0] for call in fake.calls] == ["run-operation", "build"]


def test_every_dbt_call_of_a_lake_run_gets_the_same_run_id() -> None:
    fake = FakeDbt()
    CliRunner().invoke(lake_command(fake), LAKE_ARGUMENTS)
    assert {call[1]["FOZ_DBT_LAKE_RUN_ID"] for call in fake.calls} == {ULID_1}


def test_a_passing_build_publishes_the_run(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_DBT_LAKE_PREFIX", "tests/x")
    lake = MemoryLake()
    result = CliRunner().invoke(
        lake_command(WritingDbt(lake), lake=lake), LAKE_ARGUMENTS
    )
    assert result.exit_code == 0, result.output
    assert f"published silver run {ULID_1} as {ULID_2}" in result.output
    release = current_silver(lake, "tests/x/")
    assert release is not None
    assert release.run_id == ULID_1
    assert release.files == {
        "pncp/procurements": f"silver/_runs/{ULID_1}/pncp/procurements.parquet"
    }


def test_a_failing_build_publishes_nothing() -> None:
    lake = MemoryLake()
    result = CliRunner().invoke(
        lake_command(WritingDbt(lake, code=1), lake=lake), LAKE_ARGUMENTS
    )
    assert result.exit_code == 1
    assert current_silver(lake) is None
    assert not lake.list("silver/_published/")


def test_a_build_that_writes_nothing_publishes_nothing() -> None:
    lake = MemoryLake()
    result = CliRunner().invoke(lake_command(FakeDbt(), lake=lake), LAKE_ARGUMENTS)
    assert result.exit_code == 0, result.output
    assert "nothing to publish" in result.output
    assert not lake.objects


class RefusingLake(MemoryLake):
    def put_bytes(self, key: str, data: bytes) -> None:
        if key.startswith("silver/_published/"):
            raise KeyExistsError(key)
        super().put_bytes(key, data)


def test_a_lake_that_refuses_the_record_fails_the_command() -> None:
    lake = RefusingLake()
    result = CliRunner().invoke(
        lake_command(WritingDbt(lake), lake=lake), LAKE_ARGUMENTS
    )
    assert result.exit_code == 1
    assert f"cannot publish silver run {ULID_1}" in result.output


def test_lake_views_arguments_name_the_operation_and_target() -> None:
    arguments = lake_views_arguments(PROJECT)
    assert arguments[:2] == ["run-operation", "create_lake_bronze_views"]
    assert arguments[-2:] == ["--target", "lake"]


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
    assert all(table.get("meta", {}).get("lake_path") for table in bronze["tables"])
    registry = load_registry()
    expected = {
        table_name(source.name, dataset.name): dataset_path(source.name, dataset.name)
        for source in registry.sources.values()
        for dataset in source.datasets
    }
    assert declared == expected


@pytest.fixture
def plain_project(tmp_path: Path) -> Path:
    copy = tmp_path / "transform"
    shutil.copytree(PROJECT, copy, ignore=shutil.ignore_patterns("target", "logs"))
    config = copy / "dbt_project.yml"
    text = config.read_text()
    untagged = (
        text.replace("      pncp:\n        +tags: [lake]\n", "")
        .replace("      receita_cnpj:\n        +tags: [lake]\n", "")
        .replace("      cgu_sanctions:\n        +tags: [lake]\n", "")
        .replace("      +schema: gold\n      +tags: [lake]\n", "      +schema: gold\n")
    )
    assert "[lake]" not in untagged
    config.write_text(untagged)
    return copy


@pytest.fixture
def project(plain_project: Path) -> Path:
    (plain_project / "models" / "lake_smoke.sql").write_text(SMOKE)
    (plain_project / "models" / "lake_smoke_empty.sql").write_text(SMOKE_EMPTY)
    return plain_project


@pytest.fixture
def lake_run(
    lake: PrefixedLake, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Callable[..., int]:
    settings = minio_settings(monkeypatch).model_copy(
        update={"lake_duckdb_path": str(tmp_path / "lake.duckdb")}
    )
    monkeypatch.setenv("FOZ_DBT_LAKE_PREFIX", lake.prefix.rstrip("/"))
    monkeypatch.setenv("FOZ_DBT_LAKE_ALLOW_EMPTY", "true")

    def run(
        project_dir: Path,
        extension_directory: str | None = None,
        *select: str,
    ) -> int:
        chosen = settings
        if extension_directory is not None:
            chosen = settings.model_copy(
                update={"lake_duckdb_extension_directory": extension_directory}
            )
        arguments = ["--project-dir", str(project_dir), "--target", "lake"]
        for selector in select:
            arguments += ["--select", selector]
        result = CliRunner().invoke(
            transform_command(settings=lambda: chosen), arguments
        )
        return result.exit_code

    return run


def write_run(
    parquet: BronzeParquet, key: str, run_id: str, payloads: Sequence[str]
) -> None:
    partition = Partition(SOURCE, DATASET, key)
    with parquet.writer(partition, run_id, LOADED_AT) as writer:
        for number, payload in enumerate(payloads, start=1):
            writer.add(number, payload, f"{run_id}-{payload}")
        writer.write()


def built(
    path: Path, query: str, parameters: Sequence[str] = ()
) -> list[tuple[Any, ...]]:
    connection = duckdb.connect(str(path), read_only=True)
    try:
        return connection.execute(query, list(parameters)).fetchall()
    finally:
        connection.close()


def test_lake_target_reads_only_the_latest_run_of_each_partition(
    parquet: BronzeParquet, project: Path, lake_run: Callable[..., int], tmp_path: Path
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}', '{"a":2}'])
    write_run(parquet, "2026-12-01", "RUN0003", ['{"a":3}'])
    write_run(parquet, "2026-12-01", "RUN0002", ['{"a":9}', '{"a":9}', '{"a":9}'])
    write_run(parquet, "2026-12-02", "RUN0001", ['{"b":1}', '{"b":2}'])
    assert lake_run(project) == 0
    rows = built(
        tmp_path / "lake.duckdb",
        "SELECT partition_key, run_id, records, payloads FROM lake_smoke "
        "ORDER BY partition_key",
    )
    assert rows == [
        ("2026-12-01", "RUN0003", 1, '{"a":3}'),
        ("2026-12-02", "RUN0001", 2, '{"b":1},{"b":2}'),
    ]


def test_superseded_files_are_never_opened(
    parquet: BronzeParquet,
    lake: PrefixedLake,
    project: Path,
    lake_run: Callable[..., int],
    tmp_path: Path,
) -> None:
    write_run(parquet, "2026-12-01", "RUN0002", ['{"a":2}'])
    folder = f"bronze/{SOURCE}/{DATASET}/2026-12-01"
    lake.put_bytes(f"{folder}/RUN0001.parquet", b"not a parquet file")
    assert lake_run(project) == 0
    rows = built(tmp_path / "lake.duckdb", "SELECT run_id, records FROM lake_smoke")
    assert rows == [("RUN0002", 1)]


def test_lake_target_exposes_the_bronze_columns_and_empty_sources(
    parquet: BronzeParquet, project: Path, lake_run: Callable[..., int], tmp_path: Path
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    assert lake_run(project) == 0
    database = tmp_path / "lake.duckdb"
    assert built(database, "SELECT records FROM lake_smoke_empty") == [(0,)]
    described = built(
        database,
        "SELECT column_name FROM duckdb_columns() "
        "WHERE schema_name = 'bronze' AND table_name = $1 ORDER BY column_index",
        [EMPTY_TABLE],
    )
    assert [name for (name,) in described] == BRONZE_COLUMNS


def test_a_plain_lake_run_builds_the_views_and_exits_cleanly(
    parquet: BronzeParquet,
    plain_project: Path,
    lake_run: Callable[..., int],
    tmp_path: Path,
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}', '{"a":2}'])
    assert lake_run(plain_project) == 0
    views = dict(
        built(
            tmp_path / "lake.duckdb",
            "SELECT view_name, sql FROM duckdb_views() WHERE schema_name = 'bronze'",
        )
    )
    registered = {
        table_name(source.name, dataset.name)
        for source in load_registry().sources.values()
        for dataset in source.datasets
    }
    assert set(views) == registered
    assert "RUN0001.parquet" in views[TABLE]


def test_a_source_without_files_fails_the_run_naming_the_location(
    parquet: BronzeParquet,
    plain_project: Path,
    lake_run: Callable[..., int],
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    monkeypatch.delenv("FOZ_DBT_LAKE_ALLOW_EMPTY")
    assert lake_run(plain_project) != 0
    output = capfd.readouterr().out
    assert f"/{os.environ['FOZ_DBT_LAKE_PREFIX']}/bronze/" in output
    assert "FOZ_DBT_LAKE_ALLOW_EMPTY" in output


def bronze_tables() -> list[str]:
    return sorted(
        table_name(source.name, dataset.name)
        for source in load_registry().sources.values()
        for dataset in source.datasets
    )


def test_a_listed_source_may_be_empty_and_one_with_files_is_still_read(
    parquet: BronzeParquet,
    plain_project: Path,
    lake_run: Callable[..., int],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}', '{"a":2}'])
    listed = " , ".join(bronze_tables())
    monkeypatch.setenv("FOZ_DBT_LAKE_ALLOW_EMPTY", f" {listed}, ")
    assert lake_run(plain_project) == 0
    views = dict(
        built(
            tmp_path / "lake.duckdb",
            "SELECT view_name, sql FROM duckdb_views() WHERE schema_name = 'bronze'",
        )
    )
    assert "RUN0001.parquet" in views[TABLE]
    assert "read_parquet" not in views[EMPTY_TABLE]


def test_a_source_without_files_that_is_not_listed_still_fails(
    parquet: BronzeParquet,
    plain_project: Path,
    lake_run: Callable[..., int],
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    listed = [name for name in bronze_tables() if name not in {TABLE, EMPTY_TABLE}]
    monkeypatch.setenv("FOZ_DBT_LAKE_ALLOW_EMPTY", ",".join(listed))
    assert lake_run(plain_project) != 0
    output = capfd.readouterr().out
    assert "no bronze Parquet files at" in output
    assert f"for source {EMPTY_TABLE}" in output


def test_a_listed_name_that_is_no_bronze_source_fails_the_run(
    parquet: BronzeParquet,
    plain_project: Path,
    lake_run: Callable[..., int],
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    listed = ",".join([*bronze_tables(), "receita_cnpj__compnies"])
    monkeypatch.setenv("FOZ_DBT_LAKE_ALLOW_EMPTY", listed)
    assert lake_run(plain_project) != 0
    output = capfd.readouterr().out
    assert "names no bronze source: receita_cnpj__compnies" in output


def test_a_selection_without_lake_models_fails_the_real_command(
    plain_project: Path, lake_run: Callable[..., int]
) -> None:
    assert lake_run(plain_project, None, "silver") == 1


def test_a_bronze_source_without_lake_path_fails_the_run(
    parquet: BronzeParquet,
    plain_project: Path,
    lake_run: Callable[..., int],
    capfd: pytest.CaptureFixture[str],
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    sources = plain_project / "models" / "sources.yml"
    text = sources.read_text()
    stripped = re.sub(r"        meta:\n          lake_path: .*\n", "", text, count=1)
    assert stripped != text
    sources.write_text(stripped)
    assert lake_run(plain_project) != 0
    output = capfd.readouterr().out
    assert "has no meta.lake_path" in output


def test_lake_target_does_not_install_extensions(
    parquet: BronzeParquet, project: Path, lake_run: Callable[..., int], tmp_path: Path
) -> None:
    write_run(parquet, "2026-12-01", "RUN0001", ['{"a":1}'])
    empty = tmp_path / "no-extensions"
    empty.mkdir()
    assert lake_run(project, str(empty)) != 0
    assert not any(empty.rglob("*.duckdb_extension"))


ORPHAN_PARENT = "{{ config(materialized='table', tags=['lake']) }}\nselect 1 as id\n"
ORPHAN_CHILD = (
    "{{ config(materialized='table', tags=['lake']) }}\nselect 2 as parent_id\n"
)


@pytest.fixture
def orphan_project(plain_project: Path) -> Path:
    gold: dict[str, Any] = yaml.safe_load(
        (PROJECT / "models" / "gold" / "schema.yml").read_text()
    )
    severities: set[str] = {
        test["relationships"]["config"]["severity"]
        for model in gold["models"]
        for column in model.get("columns", [])
        for test in column.get("data_tests", [])
        if isinstance(test, dict) and "relationships" in test
    }
    assert len(severities) == 1
    models = plain_project / "models"
    (models / "sample_parent.sql").write_text(ORPHAN_PARENT)
    (models / "sample_child.sql").write_text(ORPHAN_CHILD)
    schema: dict[str, Any] = {
        "version": 2,
        "models": [
            {"name": "sample_parent", "columns": [{"name": "id"}]},
            {
                "name": "sample_child",
                "columns": [
                    {
                        "name": "parent_id",
                        "data_tests": [
                            {
                                "relationships": {
                                    "arguments": {
                                        "to": "ref('sample_parent')",
                                        "field": "id",
                                    },
                                    "config": {"severity": severities.pop()},
                                }
                            }
                        ],
                    }
                ],
            },
        ],
    }
    (models / "sample.yml").write_text(json.dumps(schema))
    return plain_project


def test_a_missing_parent_fails_the_transform(
    orphan_project: Path,
    lake_run: Callable[..., int],
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("FOZ_DBT_SAMPLE", raising=False)
    assert lake_run(orphan_project, None, "sample_parent", "sample_child") != 0
    assert "Got 1 result" in capfd.readouterr().out


def test_a_missing_parent_only_warns_for_a_sample(
    orphan_project: Path,
    lake_run: Callable[..., int],
    monkeypatch: pytest.MonkeyPatch,
    capfd: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FOZ_DBT_SAMPLE", "true")
    assert lake_run(orphan_project, None, "sample_parent", "sample_child") == 0
    assert "WARN" in capfd.readouterr().out
