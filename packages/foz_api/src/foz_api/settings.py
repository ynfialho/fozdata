"""API settings, read from ``FOZ_API_*`` environment variables."""

from collections.abc import Callable
from typing import Self, cast

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from foz_api.core.auth import MAX_CACHE_SECONDS
from foz_api.core.errors import DEFAULT_PROBLEM_BASE
from foz_api.core.exports import (
    DEFAULT_ROOT,
    LEASE_SECONDS,
    MAX_ATTEMPTS,
    SIGNED_URL_SECONDS,
)


class ApiSettings(BaseSettings):
    """Knobs of the API process; connections come from ``foz_common``."""

    model_config = SettingsConfigDict(
        env_prefix="FOZ_API_",
        extra="ignore",
        frozen=True,
        hide_input_in_errors=True,
    )

    redis_prefix: str = "foz:"
    plan_cache_seconds: float = Field(default=MAX_CACHE_SECONDS, ge=0, le=60)
    flush_interval_seconds: float = Field(default=60, gt=0)
    upgrade_url: str = "/pricing"
    problem_base: str = DEFAULT_PROBLEM_BASE
    pool_min_size: int = Field(default=1, ge=0)
    pool_max_size: int = Field(default=10, ge=1)
    sync_lag_seconds: float = Field(default=300, ge=0)
    max_streams: int = Field(default=4, ge=1)
    acquire_timeout_seconds: float = Field(default=5, gt=0)
    stream_retry_after_seconds: int = Field(default=1, ge=1)
    exports_root: str = Field(default=DEFAULT_ROOT, pattern=r"^([A-Za-z0-9_.-]+/)*$")
    signed_url_seconds: int = Field(default=SIGNED_URL_SECONDS, ge=60, le=604800)
    export_lease_seconds: float = Field(default=LEASE_SECONDS, gt=0)
    export_max_attempts: int = Field(default=MAX_ATTEMPTS, ge=1)

    @model_validator(mode="after")
    def _streams_leave_room_in_the_pool(self) -> Self:
        if self.max_streams >= self.pool_max_size:
            msg = "max_streams must be below pool_max_size"
            raise ValueError(msg)
        return self

    @classmethod
    def load(cls, env_file: str | None = ".env") -> Self:
        """Read settings from the environment and an optional dotenv file."""
        factory = cast("Callable[..., Self]", cls)
        return factory(_env_file=env_file)
