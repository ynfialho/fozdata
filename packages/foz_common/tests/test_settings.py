"""Tests for Settings and logging."""

import logging
import os
import traceback
from pathlib import Path

import pytest
from foz_common.errors import ConfigurationError
from foz_common.logging import configure_logging, get_logger
from foz_common.settings import (
    POSTGRES_SCHEMES,
    VALKEY_SCHEMES,
    Settings,
    require_url,
)
from pydantic import ValidationError


def test_settings_read_foz_prefixed_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_LAKE_ACCESS_KEY", "key")
    monkeypatch.setenv("FOZ_LAKE_SECRET_KEY", "hunter2-value")
    monkeypatch.setenv("FOZ_LAKE_BUCKET", "other")
    settings = Settings.load(env_file=None)
    assert settings.lake_access_key == "key"
    assert settings.lake_secret_key is not None
    assert settings.lake_secret_key.get_secret_value() == "hunter2-value"
    assert settings.lake_bucket == "other"
    assert "hunter2-value" not in repr(settings)


def test_credentials_and_endpoint_are_optional(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in ("ACCESS_KEY", "SECRET_KEY", "ENDPOINT_URL"):
        monkeypatch.delenv(f"FOZ_LAKE_{name}", raising=False)
    monkeypatch.setenv("LAKE_ACCESS_KEY", "key")
    settings = Settings.load(env_file=None)
    assert settings.lake_access_key is None
    assert settings.lake_secret_key is None
    assert settings.lake_endpoint_url is None


def test_timezone_defaults_to_sao_paulo(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FOZ_TIMEZONE", raising=False)
    assert Settings.load(env_file=None).timezone == "America/Sao_Paulo"


@pytest.mark.parametrize("value", ["Mars/Olympus", "../etc"])
def test_unknown_timezone_is_rejected(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("FOZ_TIMEZONE", value)
    with pytest.raises(ValueError, match=r"timezone|key"):
        Settings.load(env_file=None)


def test_blank_endpoint_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_LAKE_ENDPOINT_URL", "")
    assert Settings.load(env_file=None).lake_endpoint_url is None


def test_jobs_engine_defaults_to_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FOZ_JOBS_ENGINE", raising=False)
    assert Settings.load(env_file=None).jobs_engine == "postgres"


def test_jobs_engine_accepts_lake(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_JOBS_ENGINE", "lake")
    assert Settings.load(env_file=None).jobs_engine == "lake"


@pytest.mark.parametrize(
    ("value", "engine"),
    [("", "postgres"), ("   ", "postgres"), (" lake", "lake"), ("lake ", "lake")],
)
def test_jobs_engine_ignores_blank_and_padding(
    monkeypatch: pytest.MonkeyPatch, value: str, engine: str
) -> None:
    monkeypatch.setenv("FOZ_JOBS_ENGINE", value)
    assert Settings.load(env_file=None).jobs_engine == engine


def test_unknown_jobs_engine_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_JOBS_ENGINE", "duckdb")
    with pytest.raises(ValidationError, match="jobs_engine") as caught:
        Settings.load(env_file=None)
    assert "duckdb" not in str(caught.value)


def test_configure_logging_sets_level() -> None:
    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers, root.level
    try:
        configure_logging("debug")
        assert root.level == logging.DEBUG
        assert len(root.handlers) == 1
        assert get_logger("foz.test").name == "foz.test"
    finally:
        root.handlers = saved_handlers
        root.setLevel(saved_level)


def test_configure_logging_keeps_http_libraries_quiet() -> None:
    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers, root.level
    try:
        configure_logging("debug")
        assert logging.getLogger("httpx").level == logging.WARNING
        assert logging.getLogger("httpcore").level == logging.WARNING
    finally:
        root.handlers = saved_handlers
        root.setLevel(saved_level)


def test_leftover_lume_variables_are_rejected_by_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LUME_DATABASE_URL", "postgresql://old")
    monkeypatch.setenv("lume_lake_bucket", "old")
    with pytest.raises(
        ValueError, match="LUME_DATABASE_URL, LUME_LAKE_BUCKET"
    ) as caught:
        Settings.load(env_file=None)
    assert "FOZ_DATABASE_URL, FOZ_LAKE_BUCKET" in str(caught.value)
    assert "postgresql://old" not in str(caught.value)


def test_leftover_lume_variables_in_the_dotenv_file_are_rejected(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dotenv = tmp_path / ".env"
    dotenv.write_text("FOZ_LAKE_BUCKET=fine\nLUME_VALKEY_URL=redis://old\n")
    with pytest.raises(ConfigurationError, match="LUME_VALKEY_URL") as caught:
        Settings.load(env_file=str(dotenv))
    assert "FOZ_VALKEY_URL" in str(caught.value)
    assert "redis://old" not in str(caught.value)


def test_a_dotenv_file_without_lume_variables_still_loads(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("FOZ_LAKE_BUCKET", raising=False)
    dotenv = tmp_path / ".env"
    dotenv.write_text("FOZ_LAKE_BUCKET=fine\nOTHER_TOOL=1\n")
    assert Settings.load(env_file=str(dotenv)).lake_bucket == "fine"


def test_no_lume_variable_is_not_an_error(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.upper().startswith("LUME_"):
            monkeypatch.delenv(name)
    assert Settings.load(env_file=None).log_level


def test_a_validation_error_never_prints_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_LAKE_SECRET_KEY", "hunter2-secret")
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_THREADS", "leaked-value")
    with pytest.raises(ValidationError) as caught:
        Settings.load(env_file=None)
    message = str(caught.value)
    assert "lake_duckdb_threads" in message
    assert "leaked-value" not in message
    assert "hunter2-secret" not in message


def test_leftover_lume_variables_never_print_any_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_LAKE_SECRET_KEY", "hunter2-secret")
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_THREADS", "leaked-value")
    monkeypatch.setenv("LUME_DATABASE_URL", "postgresql://u:old-password@db/x")
    with pytest.raises(ConfigurationError, match="LUME_DATABASE_URL") as caught:
        Settings.load(env_file=None)
    message = str(caught.value)
    for value in ("hunter2-secret", "leaked-value", "old-password"):
        assert value not in message


DATABASE = "postgresql://foz:pass@db:5432/foz"
GOOD_URLS = [
    ("FOZ_DATABASE_URL", DATABASE),
    ("FOZ_DATABASE_URL", "postgres://foz@localhost/foz"),
    ("FOZ_DATABASE_URL", "postgresql://foz:p%40ss%2Fw@db/foz?sslmode=require"),
    ("FOZ_DATABASE_URL", "postgresql:///foz"),
    ("FOZ_VALKEY_URL", "redis://localhost:6379/0"),
    ("FOZ_VALKEY_URL", "rediss://:p%40ss@cache.example:6380/1"),
    ("FOZ_VALKEY_URL", "unix:///var/run/valkey.sock"),
]
BAD_URLS = [
    ("FOZ_DATABASE_URL", "postgres//foz:hunter2@db/foz", "must start with"),
    ("FOZ_DATABASE_URL", "host=db password=hunter2", "must start with"),
    ("FOZ_DATABASE_URL", "mysql://foz:hunter2@db/foz", "must start with"),
    ("FOZ_DATABASE_URL", "postgresql://foz:hun/ter2@127.0.0.1/foz", "valid port"),
    ("FOZ_DATABASE_URL", "postgresql://foz:hunter2@db:port/foz", "valid port"),
    ("FOZ_DATABASE_URL", "postgresql://foz:hun@ter2@nohost.invalid/foz", "unescaped @"),
    ("FOZ_VALKEY_URL", "http://:hunter2@cache:6379", "must start with"),
    ("FOZ_VALKEY_URL", "redis://:hun@ter2@cache:6379/0", "unescaped @"),
    ("FOZ_VALKEY_URL", "redis://:hun/ter2@cache:6379", "valid port"),
]


@pytest.mark.parametrize(("variable", "value"), GOOD_URLS)
def test_usable_connection_urls_are_accepted(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    monkeypatch.setenv(variable, value)
    assert Settings.load(env_file=None).model_dump()[variable[4:].lower()] == value


@pytest.mark.parametrize(("variable", "value", "problem"), BAD_URLS)
def test_a_malformed_connection_url_is_refused_without_quoting_it(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str, problem: str
) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValidationError) as caught:
        Settings.load(env_file=None)
    (item,) = caught.value.errors(include_input=False)
    assert item["loc"] == (variable[4:].lower(),)
    assert problem in item["msg"]
    for part in ("hunter2", "hun", "ter2"):
        assert part not in item["msg"]


@pytest.mark.parametrize(("variable", "value", "problem"), BAD_URLS)
def test_require_url_names_only_the_variable(
    variable: str, value: str, problem: str
) -> None:
    schemes = POSTGRES_SCHEMES if variable == "FOZ_DATABASE_URL" else VALKEY_SCHEMES
    with pytest.raises(ConfigurationError, match=rf"^{variable} ") as caught:
        require_url(variable, value, schemes)
    assert problem in str(caught.value)
    for part in ("hunter2", "hun", "ter2"):
        assert part not in str(caught.value)


def test_require_url_returns_a_good_url() -> None:
    assert require_url("FOZ_DATABASE_URL", DATABASE, POSTGRES_SCHEMES) == DATABASE


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("FOZ_DATABASE_URL", "postgresql://foz:hunter2@x@h/foz"),
        ("FOZ_DATABASE_URL", "postgresql://foz:hun/ter2@127.0.0.1/foz"),
        ("FOZ_DATABASE_URL", "postgres//foz:hunter2@db/foz"),
        ("FOZ_VALKEY_URL", "redis://:hun@ter2@cache:6379/0"),
        ("FOZ_VALKEY_URL", "redis//:hunter2@cache"),
    ],
)
def test_a_rejected_url_is_in_neither_the_error_nor_its_traceback(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValidationError) as caught:
        Settings.load(env_file=None)
    error = caught.value
    lines = traceback.format_exception(type(error), error, error.__traceback__)
    printed = "".join([str(error), repr(error), *lines])
    for part in ("hunter2", "hun", "ter2", value):
        assert part not in printed
