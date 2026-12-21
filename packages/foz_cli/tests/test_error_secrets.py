"""A malformed connection URL never reaches the terminal, the log or a traceback."""

import asyncio
import logging
import os
import subprocess
import sys
from pathlib import Path

import pytest
from click.testing import CliRunner
from foz_cli.connections import connect, create_pool
from foz_cli.main import build_cli
from foz_common.errors import ConfigurationError

KEPT_VARIABLE = "FOZ_LAKE_DUCKDB_EXTENSION_DIRECTORY"
PARTS = ("hunter2", "hun", "ter2")
BAD_DATABASES = [
    "postgres//foz:hunter2@db/foz",
    "postgresql://foz:hun/ter2@127.0.0.1/foz",
    "postgresql://foz:hun@ter2@nohost.invalid/foz",
]
BAD_VALKEYS = [
    "redis//:hunter2@localhost",
    "redis://:hun/ter2@localhost:6379",
    "redis://:hun@ter2@nohost.invalid:6379/0",
]
GOOD_DATABASE = "postgresql://foz:fine@127.0.0.1:1/foz"
GOOD_VALKEY = "redis://127.0.0.1:1/0"
DRIVERS = [
    pytest.param(["publish", "awards"], id="psycopg-publish"),
    pytest.param(
        ["load", "pncp", "awards", "--since", "2024-01-01"], id="psycopg-load"
    ),
    pytest.param(
        ["keys", "create", "--account", "a", "--plan", "free"], id="asyncpg-keys"
    ),
    pytest.param(["snapshot", "awards", "--full"], id="asyncpg-snapshot"),
    pytest.param(["export-worker", "--once"], id="asyncpg-valkey-export-worker"),
]


def assert_no_secret(text: str) -> None:
    for part in PARTS:
        assert part not in text


@pytest.fixture
def clean_environment(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in [name for name in os.environ if name.startswith("FOZ_")]:
        if name != KEPT_VARIABLE:
            monkeypatch.delenv(name)
    monkeypatch.setenv("FOZ_LAKE_ACCESS_KEY", "lake-key")
    monkeypatch.setenv("FOZ_LAKE_SECRET_KEY", "lake-secret")
    monkeypatch.chdir(tmp_path)


def run(arguments: list[str]) -> tuple[int, str]:
    result = CliRunner().invoke(build_cli(), arguments)
    assert result.exception is None or isinstance(result.exception, SystemExit)
    return result.exit_code, result.output + result.stdout + result.stderr


@pytest.mark.parametrize("arguments", DRIVERS)
@pytest.mark.parametrize("database", BAD_DATABASES)
def test_a_malformed_database_url_names_only_the_variable(
    arguments: list[str],
    database: str,
    clean_environment: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("FOZ_DATABASE_URL", database)
    monkeypatch.setenv("FOZ_VALKEY_URL", GOOD_VALKEY)
    with caplog.at_level(logging.DEBUG):
        code, output = run(arguments)
    assert code == 1
    assert output.startswith("Error: invalid settings: FOZ_DATABASE_URL: ")
    assert "Traceback" not in output
    assert_no_secret(output)
    assert_no_secret(caplog.text)


@pytest.mark.parametrize("valkey", BAD_VALKEYS)
def test_a_malformed_valkey_url_names_only_the_variable(
    valkey: str,
    clean_environment: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("FOZ_DATABASE_URL", GOOD_DATABASE)
    monkeypatch.setenv("FOZ_VALKEY_URL", valkey)
    with caplog.at_level(logging.DEBUG):
        code, output = run(["export-worker", "--once"])
    assert code == 1
    assert output.startswith("Error: invalid settings: FOZ_VALKEY_URL: ")
    assert_no_secret(output)
    assert_no_secret(caplog.text)


@pytest.mark.parametrize("database", BAD_DATABASES)
def test_the_script_reports_a_malformed_url_before_any_command(
    database: str, tmp_path: Path
) -> None:
    env = {
        key: value
        for key, value in os.environ.items()
        if key != "PYTHONPATH" and (key == KEPT_VARIABLE or not key.startswith("FOZ_"))
    }
    env["FOZ_DATABASE_URL"] = database
    completed = subprocess.run(
        [sys.executable, "-c", "from foz_cli.main import main; main()", "lake", "gc"],
        capture_output=True,
        check=False,
        cwd=tmp_path,
        env=env,
        text=True,
        timeout=120,
    )
    assert completed.returncode == 1
    assert completed.stderr.startswith("Error: invalid settings: FOZ_DATABASE_URL: ")
    assert_no_secret(completed.stdout + completed.stderr)


@pytest.mark.parametrize("database", BAD_DATABASES)
def test_the_asyncpg_openers_check_the_dsn_themselves(database: str) -> None:
    for opened in (connect(database), create_pool(database, min_size=1, max_size=2)):
        with pytest.raises(ConfigurationError, match=r"^FOZ_DATABASE_URL ") as caught:
            asyncio.run(opened)
        assert_no_secret(str(caught.value))
        assert caught.value.__cause__ is None
