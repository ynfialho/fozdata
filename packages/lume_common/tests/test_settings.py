"""Tests for Settings and logging."""

import logging

import pytest
from lume_common.logging import configure_logging, get_logger
from lume_common.settings import Settings


def test_settings_read_lume_prefixed_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LUME_LAKE_ACCESS_KEY", "key")
    monkeypatch.setenv("LUME_LAKE_SECRET_KEY", "hunter2-value")
    monkeypatch.setenv("LUME_LAKE_BUCKET", "other")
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
        monkeypatch.delenv(f"LUME_LAKE_{name}", raising=False)
    monkeypatch.setenv("LAKE_ACCESS_KEY", "key")
    settings = Settings.load(env_file=None)
    assert settings.lake_access_key is None
    assert settings.lake_secret_key is None
    assert settings.lake_endpoint_url is None


def test_timezone_defaults_to_sao_paulo(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LUME_TIMEZONE", raising=False)
    assert Settings.load(env_file=None).timezone == "America/Sao_Paulo"


@pytest.mark.parametrize("value", ["Mars/Olympus", "../etc"])
def test_unknown_timezone_is_rejected(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("LUME_TIMEZONE", value)
    with pytest.raises(ValueError, match=r"timezone|key"):
        Settings.load(env_file=None)


def test_blank_endpoint_is_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LUME_LAKE_ENDPOINT_URL", "")
    assert Settings.load(env_file=None).lake_endpoint_url is None


def test_configure_logging_sets_level() -> None:
    root = logging.getLogger()
    saved_handlers, saved_level = root.handlers, root.level
    try:
        configure_logging("debug")
        assert root.level == logging.DEBUG
        assert len(root.handlers) == 1
        assert get_logger("lume.test").name == "lume.test"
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
