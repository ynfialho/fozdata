"""Environment-driven settings shared by every Lumescope process."""

import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Self, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Configuration read from FOZ_* environment variables or a local .env."""

    model_config = SettingsConfigDict(env_prefix="FOZ_", extra="ignore", frozen=True)

    log_level: str = "INFO"
    timezone: str = "America/Sao_Paulo"
    database_url: str = "postgresql://lumescope:lumescope-dev@localhost:5432/lumescope"
    valkey_url: str = "redis://localhost:6379/0"
    lake_endpoint_url: str | None = None
    lake_bucket: str = "lumescope-lake"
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
