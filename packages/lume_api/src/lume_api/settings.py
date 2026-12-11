"""API settings, read from ``LUME_API_*`` environment variables."""

from collections.abc import Callable
from typing import Self, cast

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from lume_api.core.auth import MAX_CACHE_SECONDS
from lume_api.core.errors import DEFAULT_PROBLEM_BASE


class ApiSettings(BaseSettings):
    """Knobs of the API process; connections come from ``lume_common``."""

    model_config = SettingsConfigDict(
        env_prefix="LUME_API_", extra="ignore", frozen=True
    )

    redis_prefix: str = "lume:"
    plan_cache_seconds: float = Field(default=MAX_CACHE_SECONDS, ge=0, le=60)
    flush_interval_seconds: float = Field(default=60, gt=0)
    upgrade_url: str = "/pricing"
    problem_base: str = DEFAULT_PROBLEM_BASE
    pool_min_size: int = Field(default=1, ge=0)
    pool_max_size: int = Field(default=10, ge=1)
    sync_lag_seconds: float = Field(default=300, ge=0)

    @classmethod
    def load(cls, env_file: str | None = ".env") -> Self:
        """Read settings from the environment and an optional dotenv file."""
        factory = cast("Callable[..., Self]", cls)
        return factory(_env_file=env_file)
