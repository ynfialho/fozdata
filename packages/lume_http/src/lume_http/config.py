"""Per-source HTTP settings."""

import math
from collections.abc import Mapping
from dataclasses import dataclass, field

from lume_common import __version__
from pydantic import SecretStr

from lume_http.errors import InvalidConfigError

DEFAULT_MAX_RETRIES = 5
DEFAULT_TIMEOUT_S = 30.0


def default_user_agent() -> str:
    """Return the generic User-Agent sent when a config does not override it."""
    return f"Lumescope-ingest/{__version__}"


@dataclass(frozen=True)
class HttpConfig:
    """How to talk to one upstream host.

    ``headers`` and ``query_params`` are sent on every request. Values that are
    credentials must be ``SecretStr`` read from ``lume_common.settings``; they
    are unwrapped only when the request is built and never logged.
    """

    base_url: str
    requests_per_second: float
    timeout_s: float = DEFAULT_TIMEOUT_S
    max_retries: int = DEFAULT_MAX_RETRIES
    headers: Mapping[str, str | SecretStr] = field(default_factory=dict[str, str])
    query_params: Mapping[str, str | SecretStr] = field(default_factory=dict[str, str])
    user_agent: str = field(default_factory=default_user_agent)

    def __post_init__(self) -> None:
        if not self.base_url:
            raise InvalidConfigError("base_url", "must not be empty")
        if not math.isfinite(self.requests_per_second) or self.requests_per_second <= 0:
            raise InvalidConfigError(
                "requests_per_second", "must be positive and finite"
            )
        if not math.isfinite(self.timeout_s) or self.timeout_s <= 0:
            raise InvalidConfigError("timeout_s", "must be positive and finite")
        if self.max_retries < 0:
            raise InvalidConfigError("max_retries", "must not be negative")


def reveal(value: str | SecretStr) -> str:
    """Return the plain text of a config value."""
    return value.get_secret_value() if isinstance(value, SecretStr) else value
