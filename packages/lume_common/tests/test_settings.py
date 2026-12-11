"""Tests for Settings and logging."""

import logging

import pytest
from lume_common.logging import configure_logging, get_logger
from lume_common.settings import Settings
from pydantic import ValidationError


def test_settings_read_lume_prefixed_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LUME_LAKE_ACCESS_KEY", "key")
    monkeypatch.setenv("LUME_LAKE_SECRET_KEY", "hunter2-value")
    monkeypatch.setenv("LUME_LAKE_BUCKET", "other")
    settings = Settings.load(env_file=None)
    assert settings.lake_access_key == "key"
    assert settings.lake_secret_key.get_secret_value() == "hunter2-value"
    assert settings.lake_bucket == "other"
    assert "hunter2-value" not in repr(settings)


def test_settings_ignore_unprefixed_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LUME_LAKE_ACCESS_KEY", raising=False)
    monkeypatch.delenv("LUME_LAKE_SECRET_KEY", raising=False)
    monkeypatch.setenv("LAKE_ACCESS_KEY", "key")
    monkeypatch.setenv("LAKE_SECRET_KEY", "secret")
    with pytest.raises(ValidationError):
        Settings.load(env_file=None)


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
