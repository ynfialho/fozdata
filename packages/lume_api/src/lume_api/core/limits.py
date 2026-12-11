"""Rate limits: a token bucket per API key, in Redis, sized by the plan.

The bucket lives in ``token_bucket.lua`` beside this module, so its rules do
not depend on this language. A plan refills ``requests_per_second`` tokens a
second up to ``burst``; each request takes one. Changing a plan's numbers
changes the bucket on the next request, no reset needed.

Headers follow the IETF RateLimit fields: ``RateLimit-Limit`` is the burst,
``RateLimit-Remaining`` the whole tokens left and ``RateLimit-Reset`` the
seconds until the bucket is full again.
"""

import math
from dataclasses import dataclass
from importlib import resources
from typing import Protocol, cast

from redis.asyncio import Redis

from lume_api.core.auth import PlanLimits
from lume_api.core.errors import rate_limited

SCRIPT_FILE = "token_bucket.lua"
REQUEST_COST = 1
LIMIT_HEADER = "RateLimit-Limit"
REMAINING_HEADER = "RateLimit-Remaining"
RESET_HEADER = "RateLimit-Reset"


def token_bucket_script() -> str:
    """Return the Lua source of the token bucket."""
    return resources.files(__package__).joinpath(SCRIPT_FILE).read_text("utf-8")


@dataclass(frozen=True)
class Decision:
    """The outcome of taking a token: allowed or not, and the bucket state."""

    allowed: bool
    limit: int
    remaining: int
    reset_seconds: int
    retry_after: int

    def headers(self) -> tuple[tuple[str, str], ...]:
        """Return the ``RateLimit-*`` headers of this decision."""
        return (
            (LIMIT_HEADER, str(self.limit)),
            (REMAINING_HEADER, str(self.remaining)),
            (RESET_HEADER, str(self.reset_seconds)),
        )

    def enforce(self) -> None:
        """Raise a 429 ``ApiError`` if the request was not allowed."""
        if not self.allowed:
            raise rate_limited(self.retry_after, self.headers())


def _text(value: object) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def decision(raw: list[object], burst: int) -> Decision:
    """Build a decision from the script's reply."""
    allowed, tokens, retry, until_full = (_text(value) for value in raw)
    return Decision(
        allowed=allowed == "1",
        limit=burst,
        remaining=max(0, math.floor(float(tokens))),
        reset_seconds=math.ceil(float(until_full)),
        retry_after=max(1, math.ceil(float(retry))),
    )


class Limiter(Protocol):
    """Takes a token for a key under its plan."""

    async def acquire(self, key_id: int, plan: PlanLimits) -> Decision:
        """Take one token from the key's bucket and return the decision."""
        ...


class RedisLimiter:
    """Token buckets in Redis, one per API key, keyed under ``prefix``."""

    def __init__(self, client: Redis, prefix: str) -> None:
        self._prefix = prefix
        self._script = client.register_script(token_bucket_script())

    def bucket_key(self, key_id: int) -> str:
        """Return the Redis key of an API key's bucket."""
        return f"{self._prefix}rl:{key_id}"

    async def acquire(self, key_id: int, plan: PlanLimits) -> Decision:
        """Take one token from the key's bucket and return the decision."""
        reply = await self._script(
            keys=[self.bucket_key(key_id)],
            args=[repr(plan.requests_per_second), plan.burst, REQUEST_COST],
        )
        return decision(cast("list[object]", reply), plan.burst)
