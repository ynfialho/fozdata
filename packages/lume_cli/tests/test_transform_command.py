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
from fake_source import FakeSource, RowsDataset
from fake_source.database import connect_postgres, database_url
from lume_bronze.ddl import ensure_table, table_identifier
from lume_bronze.loader import connect
from lume_cli.main import build_cli
from lume_cli.transform import (
    QUIET_ENV,
    connection_url,
    dbt_arguments,
    dbt_environment,
    dbt_executable,
    default_project_dir,
    ensure_bronze_tables,
    run_dbt,
    transform_command,
)
from lume_common.settings import Settings
from lume_datasets.registry import (
    CURSOR_COLUMNS,
    TOMBSTONE_COLUMN,
    DatasetSpec,
    load_registry,
)
from lume_ingest.contract import Source
from lume_ingest.registry import Registry
from psycopg import Connection, sql

REPO = Path(__file__).resolve().parents[3]
PROJECT = REPO / "transform"
SAMPLE = Path(__file__).resolve().parent / "bronze_sample.ndjson"
DECODED_AT_SIGN = "s@cret"
URL = "postgresql://lume:s%40cret@db.local:6543/lake"
EXIT_USAGE = 2
NEVER_LOADED_TABLES = ("never_loaded__rows", "never_loaded__more")
DOWN = "postgresql://nobody@127.0.0.1:1/none?connect_timeout=2"


class FakeDbt:
    def __init__(self, code: int = 0) -> None:
        self.code = code
        self.calls: list[tuple[list[str], dict[str, str]]] = []

    def __call__(self, arguments: Sequence[str], environment: Mapping[str, str]) -> int:
        self.calls.append((list(arguments), dict(environment)))
        return self.code


def settings_for(url: str) -> Settings:
    return Settings.model_validate({"database_url": url})


def nothing_registered() -> Registry:
    return Registry(sources={})


def registered(*sources: Source) -> Registry:
    return Registry(sources={source.name: source for source in sources})


def fake_source(name: str) -> FakeSource:
    return FakeSource(
        name,
        (RowsDataset("rows", source=name), RowsDataset("more", source=name)),
    )


def tables_in_bronze(url: str, names: Sequence[str]) -> set[str]:
    with psycopg.connect(url) as connection:
        rows = connection.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'bronze' AND table_name = ANY(%s)",
            (list(names),),
        ).fetchall()
    return {str(name) for (name,) in rows}


def count_rows(url: str, source: str, dataset: str) -> int:
    with psycopg.connect(url) as connection:
        row = connection.execute(
            sql.SQL("SELECT count(*) FROM {}").format(table_identifier(source, dataset))
        ).fetchone()
    assert row is not None
    return int(row[0])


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
    assert environment["LUME_DBT_SSLMODE"] == "prefer"


def test_environment_passes_ssl_and_timeout_parameters() -> None:
    environment = dbt_environment(f"{URL}?sslmode=require&connect_timeout=3")
    assert environment["LUME_DBT_SSLMODE"] == "require"
    assert environment["LUME_DBT_CONNECT_TIMEOUT"] == "3"


@pytest.mark.parametrize(
    "url",
    [
        "mysql://lume@db.local/lake",
        "postgresql://lume@db.local/",
        "postgresql://db.local/lake",
        "postgresql:///lake",
        "postgresql://lume@db.local:port/lake",
        "postgresql://lume@db.local:99999/lake",
        "postgresql://lume@db.local/lake?application_name=x",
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
    command = transform_command(fake, lambda: settings_for(URL), nothing_registered)
    result = CliRunner().invoke(
        command, ["--project-dir", str(PROJECT), "--select", "gold"]
    )
    assert result.exit_code == 0, result.output
    ((arguments, environment),) = fake.calls
    assert arguments == dbt_arguments(PROJECT, False, ("gold",))
    assert environment["LUME_DBT_DBNAME"] == "lake"
    assert QUIET_ENV.items() <= environment.items()


def test_command_exits_with_the_dbt_code() -> None:
    command = transform_command(
        FakeDbt(code=1), lambda: settings_for(URL), nothing_registered
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 1


def test_command_refuses_a_bad_url() -> None:
    command = transform_command(
        FakeDbt(), lambda: settings_for("mysql://x@y/z"), nothing_registered
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == EXIT_USAGE
    assert "LUME_DATABASE_URL" in result.output


def test_registered_dataset_without_bronze_gets_an_empty_table_before_dbt(
    scratch_database: str,
) -> None:
    seen: list[set[str]] = []

    def runner(arguments: Sequence[str], environment: Mapping[str, str]) -> int:
        seen.append(tables_in_bronze(scratch_database, NEVER_LOADED_TABLES))
        return 0

    command = transform_command(
        runner,
        lambda: settings_for(scratch_database),
        lambda: registered(fake_source("never_loaded")),
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 0, result.output
    assert seen == [{"never_loaded__rows", "never_loaded__more"}]
    assert count_rows(scratch_database, "never_loaded", "rows") == 0
    assert count_rows(scratch_database, "never_loaded", "more") == 0


def test_existing_bronze_tables_keep_their_rows(scratch_database: str) -> None:
    with psycopg.connect(scratch_database, autocommit=True) as connection:
        insert(connection, "loaded__rows", "2026-11-03", {"id": 1})
    command = transform_command(
        FakeDbt(),
        lambda: settings_for(scratch_database),
        lambda: registered(fake_source("loaded")),
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 0, result.output
    assert count_rows(scratch_database, "loaded", "rows") == 1
    assert count_rows(scratch_database, "loaded", "more") == 0


def test_no_connection_opens_when_nothing_is_registered() -> None:
    ensure_bronze_tables(nothing_registered(), DOWN, connect)


def test_unreachable_postgres_stops_before_dbt() -> None:
    fake = FakeDbt()
    command = transform_command(
        fake, lambda: settings_for(DOWN), lambda: registered(fake_source("anything"))
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 1
    assert result.output.startswith("Error: cannot connect to Postgres:")
    assert not fake.calls


def test_invalid_names_and_broken_sources_warn_without_stopping(
    scratch_database: str,
) -> None:
    fake = FakeDbt()
    command = transform_command(
        fake,
        lambda: settings_for(scratch_database),
        lambda: Registry(
            sources={
                "fine": fake_source("fine"),
                "x" * 60: fake_source("x" * 60),
            },
            broken={"gone": "ImportError: no module"},
        ),
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 0, result.output
    assert "skipping broken source 'gone': ImportError: no module" in result.output
    assert f"skipping {'x' * 60}/rows" in result.output
    assert tables_in_bronze(scratch_database, ["fine__rows", "fine__more"]) == {
        "fine__rows",
        "fine__more",
    }
    assert len(fake.calls) == 1


def test_a_table_that_cannot_be_created_names_itself_and_stops_before_dbt(
    scratch_database: str,
) -> None:

    def read_only(url: str) -> Connection[Any]:
        connection = connect(scratch_database)
        connection.execute("SET default_transaction_read_only = on")
        return connection

    fake = FakeDbt()
    command = transform_command(
        fake,
        lambda: settings_for(scratch_database),
        lambda: registered(fake_source("blocked")),
        read_only,
    )
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 1
    assert result.output.startswith("Error: cannot create bronze table blocked__rows:")
    assert not fake.calls


def test_the_pre_dbt_connection_uses_the_dbt_defaults() -> None:
    plain = connection_url(URL, dbt_environment(URL))
    assert urlsplit(plain).query == "sslmode=prefer&connect_timeout=10"
    tuned = f"{URL}?sslmode=require&connect_timeout=3"
    assert urlsplit(connection_url(tuned, dbt_environment(tuned))).query == (
        "sslmode=require&connect_timeout=3"
    )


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


def insert(
    connection: Connection[Any],
    table: str,
    partition_key: str,
    payload: dict[str, Any],
    run_id: str = "RUN1",
) -> None:
    source, dataset = table.split("__")
    ensure_table(connection, source, dataset)
    connection.execute(
        sql.SQL(
            "INSERT INTO {} (partition_key, run_id, schema_version, record_no, "
            "payload, payload_hash) VALUES (%s, %s, 1, "
            "(SELECT count(*) + 1 FROM {}), %s::jsonb, 'h')"
        ).format(table_identifier(source, dataset), table_identifier(source, dataset)),
        (partition_key, run_id, json.dumps(payload)),
    )


def load_sample(connection: Connection[Any]) -> None:
    for line in SAMPLE.read_text("utf-8").splitlines():
        row = json.loads(line)
        insert(connection, row["table"], row["partition_key"], row["payload"])


def first_payload(connection: Connection[Any], table: str, **match: str) -> Any:
    source, dataset = table.split("__")
    conditions = [
        sql.SQL("payload ->> {} = {}").format(sql.Literal(key), sql.Literal(value))
        for key, value in match.items()
    ]
    where = sql.SQL(" AND ").join([sql.SQL("TRUE"), *conditions])
    row = connection.execute(
        sql.SQL("SELECT payload FROM {} WHERE {} ORDER BY record_no LIMIT 1").format(
            table_identifier(source, dataset), where
        )
    ).fetchone()
    assert row is not None
    return dict(row[0])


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


def snapshot(connection: Connection[Any]) -> dict[str, dict[int, Any]]:
    return {
        dataset.name: updated_at(connection, dataset) for dataset in load_registry()
    }


def moved(before: dict[int, Any], after: dict[int, Any]) -> set[int]:
    return {row for row, stamp in after.items() if before.get(row) != stamp}


def build(url: str) -> None:
    command = transform_command(run_dbt, lambda: settings_for(url))
    result = CliRunner().invoke(command, ["--project-dir", str(PROJECT)])
    assert result.exit_code == 0, result.output


def fetch_one(connection: Connection[Any], query: str, *params: object) -> Any:
    row = connection.execute(query.encode(), params).fetchone()
    assert row is not None, query
    return row


def test_gold_tables_match_the_registry_and_rebuild_without_changes(
    scratch_database: str,
) -> None:
    with psycopg.connect(scratch_database, autocommit=True) as connection:
        load_sample(connection)
        build(scratch_database)
        first = snapshot(connection)
        for dataset in load_registry():
            assert dataset.license.strip(), dataset.name
            assert dataset.attribution.strip(), dataset.name
            assert isinstance(dataset.redistributable, bool), dataset.name
            found = columns(connection, dataset)
            assert found, f"{dataset.table} does not exist"
            assert set(dataset.fields) <= found, dataset.name
            assert {*CURSOR_COLUMNS, TOMBSTONE_COLUMN} <= found, dataset.name
            indexes = index_columns(connection, dataset)
            assert list(CURSOR_COLUMNS) in indexes, dataset.name
            for key in dataset.entity_keys:
                assert any(index[0] == key.column for index in indexes), key
            assert first[dataset.name], f"{dataset.table} is empty"
        build(scratch_database)
        assert snapshot(connection) == first


ORPHAN_BUYER = "11222333000181"
ORPHAN_PROCUREMENT = f"{ORPHAN_BUYER}-1-000001/2026"
NAME_WITH_ID = "JOAO DA SILVA 12345678901"


def test_silver_cleans_names_and_company_covers_every_buyer(
    scratch_database: str,
) -> None:
    with psycopg.connect(scratch_database, autocommit=True) as connection:
        load_sample(connection)
        award = first_payload(connection, "pncp__awards", tipoPessoa="PJ")
        insert(
            connection,
            "pncp__awards",
            "2026-12-06",
            {**award, "numeroControlePNCPCompra": ORPHAN_PROCUREMENT},
        )
        insert(
            connection,
            "pncp__awards",
            "2026-12-06",
            {
                **award,
                "sequencialResultado": 99,
                "tipoPessoa": "PF",
                "niFornecedor": None,
                "nomeRazaoSocialFornecedor": "A PERSON",
            },
        )
        company = first_payload(connection, "receita_cnpj__companies")
        insert(
            connection,
            "receita_cnpj__companies",
            "2026-11",
            {**company, "cnpj_basico": "99999999", "razao_social": NAME_WITH_ID},
        )
        build(scratch_database)
        buyer = fetch_one(
            connection,
            "SELECT count(*) FROM gold.company WHERE cnpj = %s",
            ORPHAN_BUYER,
        )
        assert buyer == (1,)
        person = fetch_one(
            connection,
            "SELECT supplier_name FROM silver.pncp__awards WHERE result_no = 99",
        )
        assert person == (None,)
        name = fetch_one(
            connection,
            "SELECT legal_name FROM silver.receita_cnpj__companies "
            "WHERE cnpj_root = '99999999'",
        )
        assert name == ("JOAO DA SILVA",)


def test_gold_follows_source_recency_and_tombstones_vanished_keys(
    scratch_database: str,
) -> None:
    with psycopg.connect(scratch_database, autocommit=True) as connection:
        load_sample(connection)
        build(scratch_database)
        before = snapshot(connection)
        procurement = first_payload(connection, "pncp__procurements")
        insert(
            connection,
            "pncp__procurements",
            "2000-01-01",
            {
                **procurement,
                "objetoCompra": "an older version",
                "dataAtualizacaoGlobal": "2000-01-01T00:00:00",
            },
            run_id="RELOAD",
        )
        build(scratch_database)
        assert snapshot(connection) == before
        insert(
            connection,
            "pncp__procurements",
            "2099-01-01",
            {
                **procurement,
                "objetoCompra": "a later version",
                "dataAtualizacaoGlobal": "2099-01-01T00:00:00",
            },
            run_id="RUN2",
        )
        award = first_payload(connection, "pncp__awards", tipoPessoa="PJ")
        insert(
            connection,
            "pncp__awards",
            "2099-01-01",
            {
                **award,
                "niFornecedor": ORPHAN_BUYER,
                "dataAtualizacao": "2099-01-01T00:00:00",
            },
            run_id="RUN2",
        )
        build(scratch_database)
        after = snapshot(connection)
        changed = fetch_one(
            connection,
            "SELECT row_id, object_description, run_id FROM gold.procurements "
            "WHERE procurement_id = %s",
            procurement["numeroControlePNCP"],
        )
        assert changed[1:] == ("a later version", "RUN2")
        assert moved(before["procurements"], after["procurements"]) == {changed[0]}
        key = (award["numeroControlePNCPCompra"], award["numeroItem"])
        old = fetch_one(
            connection,
            "SELECT deleted_at IS NOT NULL FROM gold.awards WHERE procurement_id = %s "
            "AND item_no = %s AND supplier_cnpj = %s",
            *key,
            award["niFornecedor"],
        )
        new = fetch_one(
            connection,
            "SELECT deleted_at IS NULL FROM gold.awards WHERE procurement_id = %s "
            "AND item_no = %s AND supplier_cnpj = %s",
            *key,
            ORPHAN_BUYER,
        )
        assert old == (True,)
        assert new == (True,)
        build(scratch_database)
        assert snapshot(connection) == after


DROPPED_SUPPLIER_NAMES = {
    "DROP-START": "12345678901 ACME LTDA",
    "DROP-MIDDLE": "ACME 12345678901 LTDA",
    "DROP-END": "ACME LTDA 12345678901",
    "DROP-FORMATTED": "ACME 123.456.789-01 LTDA",
    "DROP-GLUED": "ACME12345678901",
}
MASKED_BUYER_NAMES = {
    "KEEP-START": ("12345678901 CITY HALL", "CITY HALL"),
    "KEEP-MIDDLE": ("CITY 123.456.789-01 HALL", "CITY HALL"),
    "KEEP-END": ("CITY HALL 12345678901", "CITY HALL"),
}


def test_silver_contracts_drop_supplier_names_with_a_person_id(
    scratch_database: str,
) -> None:
    with psycopg.connect(scratch_database, autocommit=True) as connection:
        load_sample(connection)
        contract = first_payload(connection, "pncp__contracts", tipoPessoa="PJ")
        for control, name in DROPPED_SUPPLIER_NAMES.items():
            insert(
                connection,
                "pncp__contracts",
                "2026-12-06",
                {
                    **contract,
                    "numeroControlePNCP": control,
                    "nomeRazaoSocialFornecedor": name,
                },
            )
        for control, (raw, _) in MASKED_BUYER_NAMES.items():
            insert(
                connection,
                "pncp__contracts",
                "2026-12-06",
                {
                    **contract,
                    "numeroControlePNCP": control,
                    "nomeRazaoSocialFornecedor": "ACME LTDA",
                    "orgaoEntidade": {**contract["orgaoEntidade"], "razaoSocial": raw},
                },
            )
        insert(
            connection,
            "pncp__contracts",
            "2026-12-06",
            {
                **contract,
                "numeroControlePNCP": "KEEP-NO-NAME",
                "nomeRazaoSocialFornecedor": None,
            },
        )
        build(scratch_database)
        rows = connection.execute(
            "SELECT contract_id, buyer_name, supplier_name "
            "FROM silver.pncp__contracts "
            "WHERE contract_id LIKE 'KEEP-%' OR contract_id LIKE 'DROP-%'"
        ).fetchall()
        found = {
            contract_id: (buyer, supplier) for contract_id, buyer, supplier in rows
        }
        assert not [key for key in found if key.startswith("DROP-")]
        for control, (_, expected) in MASKED_BUYER_NAMES.items():
            assert found[control] == (expected, "ACME LTDA")
        assert found["KEEP-NO-NAME"][1] is None


def test_silver_awards_keep_and_mask_a_supplier_name_with_a_person_id(
    scratch_database: str,
) -> None:
    with psycopg.connect(scratch_database, autocommit=True) as connection:
        load_sample(connection)
        award = first_payload(connection, "pncp__awards", tipoPessoa="PJ")
        insert(
            connection,
            "pncp__awards",
            "2026-12-06",
            {
                **award,
                "sequencialResultado": 98,
                "nomeRazaoSocialFornecedor": "ACME 12345678901 LTDA",
            },
        )
        build(scratch_database)
        masked = fetch_one(
            connection,
            "SELECT supplier_name FROM silver.pncp__awards WHERE result_no = 98",
        )
        assert masked == ("ACME LTDA",)
