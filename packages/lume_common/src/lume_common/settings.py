"""Environment-driven settings shared by every Lumescope process."""

from collections.abc import Callable
from typing import Self, cast

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Configuration read from LUME_* environment variables or a local .env."""

    model_config = SettingsConfigDict(env_prefix="LUME_", extra="ignore", frozen=True)

    log_level: str = "INFO"
    database_url: str = "postgresql://lumescope@localhost:5432/lumescope"
    valkey_url: str = "redis://localhost:6379/0"
    lake_endpoint_url: str | None = "http://localhost:9000"
    lake_bucket: str = "lumescope-lake"
    lake_region: str = "us-east-1"
    lake_access_key: str
    lake_secret_key: SecretStr

    @classmethod
    def load(cls, env_file: str | None = ".env") -> Self:
        """Read settings from the environment and an optional dotenv file."""
        factory = cast("Callable[..., Self]", cls)
        return factory(_env_file=env_file)
