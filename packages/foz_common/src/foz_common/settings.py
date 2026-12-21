"""Environment-driven settings shared by every Foz Data process."""

import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Self, cast
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from foz_common.errors import ConfigurationError

POSTGRES_SCHEMES = frozenset({"postgresql", "postgres"})
VALKEY_SCHEMES = frozenset({"redis", "rediss", "unix"})


def url_problem(value: str, schemes: frozenset[str]) -> str | None:
    """Return what is wrong with a connection URL, or None when it can be used.

    The answer never quotes ``value``: a malformed URL often holds a password,
    and driver errors about it repeat part of it. A user or password with an
    ``@``, ``/``, ``:`` or ``#`` in it must be percent-encoded.
    """
    try:
        parts = urlsplit(value)
        _ = parts.port
    except ValueError:
        return "is not a URL with a valid port"
    if parts.scheme not in schemes:
        return "must start with " + " or ".join(
            sorted(f"{name}://" for name in schemes)
        )
    if parts.netloc.count("@") > 1:
        return "has a user or password with an unescaped @; percent-encode it"
    return None


def require_url(name: str, value: str, schemes: frozenset[str]) -> str:
    """Return ``value`` if it is a usable URL, else raise naming only ``name``."""
    problem = url_problem(value, schemes)
    if problem is not None:
        msg = f"{name} {problem}"
        raise ConfigurationError(msg)
    return value


class Settings(BaseSettings):
    """Configuration read from FOZ_* environment variables or a local .env."""

    model_config = SettingsConfigDict(
        env_prefix="FOZ_", extra="ignore", frozen=True, hide_input_in_errors=True
    )

    log_level: str = "INFO"
    timezone: str = "America/Sao_Paulo"
    database_url: str = "postgresql://fozdata:fozdata-dev@localhost:5432/fozdata"
    valkey_url: str = "redis://localhost:6379/0"
    lake_endpoint_url: str | None = None
    lake_bucket: str = "fozdata-lake"
    lake_region: str = "us-east-1"
    lake_access_key: str | None = None
    lake_secret_key: SecretStr | None = None
    lake_duckdb_memory_limit: str = Field(default="256MB", min_length=1)
    lake_duckdb_threads: int = Field(default=2, ge=1)
    lake_duckdb_extension_directory: str | None = None
    lake_duckdb_path: str | None = None
    lake_duckdb_temp_directory: str = Field(
        default_factory=lambda: str(Path(tempfile.gettempdir()) / "foz-duckdb"),
        min_length=1,
    )

    @field_validator(
        "lake_endpoint_url",
        "lake_duckdb_extension_directory",
        "lake_duckdb_path",
        mode="after",
    )
    @classmethod
    def _blank_is_none(cls, value: str | None) -> str | None:
        return value or None

    @field_validator("database_url", mode="after")
    @classmethod
    def _usable_database_url(cls, value: str) -> str:
        problem = url_problem(value, POSTGRES_SCHEMES)
        if problem is not None:
            raise ValueError(problem)
        return value

    @field_validator("valkey_url", mode="after")
    @classmethod
    def _usable_valkey_url(cls, value: str) -> str:
        problem = url_problem(value, VALKEY_SCHEMES)
        if problem is not None:
            raise ValueError(problem)
        return value

    @field_validator("timezone", mode="after")
    @classmethod
    def _known_timezone(cls, value: str) -> str:
        try:
            ZoneInfo(value)
        except ZoneInfoNotFoundError as error:
            msg = f"unknown timezone {value!r}"
            raise ValueError(msg) from error
        return value

    @classmethod
    def load(cls, env_file: str | None = ".env") -> Self:
        """Read settings from the environment and an optional dotenv file."""
        factory = cast("Callable[..., Self]", cls)
        return factory(_env_file=env_file)
