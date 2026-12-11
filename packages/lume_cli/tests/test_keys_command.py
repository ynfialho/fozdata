"""Tests for ``lume keys create`` against a scratch billing database."""

import asyncio
import json
import uuid
from collections.abc import Generator

import asyncpg
import pytest
from api_testing import scratch_database
from click.testing import CliRunner, Result
from lume_api.core.auth import hash_key, is_well_formed
from lume_cli.main import Providers, build_cli
from lume_ingest.registry import Registry

EXIT_ERROR = 1
EXIT_USAGE = 2


@pytest.fixture(scope="module")
def billing_db() -> Generator[str]:
    with scratch_database() as url:
        yield url


def lume(dsn: str, *args: str) -> Result:
    cli = build_cli(
        load=lambda: Registry(sources={}), providers=Providers(dsn=lambda: dsn)
    )
    return CliRunner().invoke(cli, ["keys", "create", *args])


async def stored(dsn: str, key_id: int) -> asyncpg.Record | None:
    connection = await asyncpg.connect(dsn)
    try:
        return await connection.fetchrow(
            "SELECT k.key_hash, k.display_prefix, a.name, a.plan_id "
            "FROM billing.api_keys AS k JOIN billing.accounts AS a "
            "ON a.id = k.account_id WHERE k.id = $1",
            key_id,
        )
    finally:
        await connection.close()


def test_create_prints_the_key_once_and_stores_its_hash(billing_db: str) -> None:
    account = f"acme-{uuid.uuid4().hex[:8]}"
    result = lume(billing_db, "--account", account, "--plan", "free")
    assert result.exit_code == 0, result.output
    issued = json.loads(result.stdout.strip().splitlines()[0])
    assert issued["key"].startswith("lume_live_")
    assert is_well_formed(issued["key"])
    assert (issued["account_name"], issued["plan_id"]) == (account, "free")
    assert "shown only once" in result.stderr
    row = asyncio.run(stored(billing_db, issued["key_id"]))
    assert row is not None
    assert row["key_hash"] == hash_key(issued["key"])
    assert row["display_prefix"] == issued["display_prefix"]
    assert (row["name"], row["plan_id"]) == (account, "free")


def test_create_issues_test_keys_and_reuses_the_account(billing_db: str) -> None:
    account = f"acme-{uuid.uuid4().hex[:8]}"
    first = json.loads(lume(billing_db, "--account", account, "--plan", "pro").stdout)
    second = json.loads(
        lume(billing_db, "--account", account, "--plan", "pro", "--test").stdout
    )
    assert second["key"].startswith("lume_test_")
    assert second["account_id"] == first["account_id"]
    assert second["key"] != first["key"]


def test_create_refuses_unknown_plans_and_plan_changes(billing_db: str) -> None:
    account = f"acme-{uuid.uuid4().hex[:8]}"
    unknown = lume(billing_db, "--account", account, "--plan", "gold")
    assert unknown.exit_code == EXIT_ERROR
    assert "unknown plan 'gold'" in unknown.output
    assert lume(billing_db, "--account", account, "--plan", "free").exit_code == 0
    moved = lume(billing_db, "--account", account, "--plan", "pro")
    assert moved.exit_code == EXIT_ERROR
    assert "is on plan 'free'" in moved.output


def test_create_requires_account_and_plan(billing_db: str) -> None:
    assert lume(billing_db, "--plan", "free").exit_code == EXIT_USAGE
    assert lume(billing_db, "--account", "x").exit_code == EXIT_USAGE


def test_create_reports_an_unreachable_database() -> None:
    result = lume(
        "postgresql://nobody@127.0.0.1:1/none", "--account", "a", "--plan", "free"
    )
    assert result.exit_code == EXIT_ERROR
    assert "cannot create the key" in result.output
