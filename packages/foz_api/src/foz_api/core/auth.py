"""API keys: issuing, hashing and resolving a key to its account and plan.

A key is ``foz_live_<secret>`` or ``foz_test_<secret>``. Only its SHA-256
hash is stored; the key itself is shown once, when it is created. Resolving a
key reads the account and plan limits from ``billing``, cached for at most
``cache_seconds`` (60 s by default), so changing a plan or revoking a key in
the database takes effect within that time without restarting the API.
"""

import asyncio
import hashlib
import re
import secrets
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal, Protocol

import asyncpg
from asyncpg.pool import PoolConnectionProxy
from foz_common.errors import FozError

from foz_api.core.errors import (
    MALFORMED_KEY,
    MISSING_KEY,
    REVOKED_KEY,
    UNKNOWN_KEY,
    unauthorized,
)

Environment = Literal["live", "test"]
DbConnection = asyncpg.Connection | PoolConnectionProxy
KEY_PREFIXES: dict[Environment, str] = {"live": "foz_live_", "test": "foz_test_"}
SECRET_BYTES = 30
DISPLAY_SECRET_CHARS = 6
MAX_CACHE_SECONDS = 60.0
MISS_SECONDS = 5.0
MAX_MISSES = 10_000
MAX_LOOKUPS = 4
BEARER = "bearer"
_KEY = re.compile(r"^foz_(live|test)_[A-Za-z0-9_-]{32,128}$")

_RESOLVE = """
SELECT k.id AS key_id, k.display_prefix, k.revoked_at IS NOT NULL AS revoked,
       a.id AS account_id, a.name AS account_name,
       p.id AS plan_id, p.name AS plan_name, p.requests_per_second, p.burst,
       p.records_per_month, p.exports_per_month, p.snapshots, p.history, p.tier
FROM billing.api_keys AS k
JOIN billing.accounts AS a ON a.id = k.account_id
JOIN billing.plans AS p ON p.id = a.plan_id
WHERE k.key_hash = $1
"""
_FIND_ACCOUNT = "SELECT id, plan_id FROM billing.accounts WHERE name = $1"
_PLAN_EXISTS = "SELECT 1 FROM billing.plans WHERE id = $1"
_CREATE_ACCOUNT = (
    "INSERT INTO billing.accounts (name, plan_id) VALUES ($1, $2) RETURNING id"
)
_CREATE_KEY = (
    "INSERT INTO billing.api_keys (account_id, display_prefix, key_hash) "
    "VALUES ($1, $2, $3) RETURNING id"
)


class KeyIssueError(FozError, ValueError):
    """Raised when a key cannot be issued for an account and plan."""


@dataclass(frozen=True)
class PlanLimits:
    """The limits of a plan, as ``billing.plans`` holds them.

    ``None`` for a monthly allowance means unlimited.
    """

    plan_id: str
    name: str
    requests_per_second: float
    burst: int
    records_per_month: int | None
    exports_per_month: int | None
    snapshots: bool
    history: bool
    tier: str = "free"


@dataclass(frozen=True)
class Principal:
    """Who a request acts for: the key, its account and the account's plan."""

    key_id: int
    display_prefix: str
    account_id: int
    account_name: str
    plan: PlanLimits
    revoked: bool = False


@dataclass(frozen=True)
class IssuedKey:
    """A new key. ``key`` is shown once and never stored."""

    key: str
    key_id: int
    account_id: int
    account_name: str
    plan_id: str
    display_prefix: str


def hash_key(key: str) -> str:
    """Return the hex SHA-256 of a key, as ``billing.api_keys`` stores it."""
    return hashlib.sha256(key.encode()).hexdigest()


def generate_key(environment: Environment = "live") -> str:
    """Return a new random key for an environment."""
    return KEY_PREFIXES[environment] + secrets.token_urlsafe(SECRET_BYTES)


def display_prefix(key: str) -> str:
    """Return the part of a key safe to show in lists and logs."""
    head = next((p for p in KEY_PREFIXES.values() if key.startswith(p)), "")
    return key[: len(head) + DISPLAY_SECRET_CHARS]


def is_well_formed(key: str) -> bool:
    """Return whether a string looks like a Foz Data key."""
    return _KEY.fullmatch(key) is not None


def bearer_key(authorization: str | None) -> str:
    """Return the key of an ``Authorization: Bearer <key>`` header value.

    Raises an ``ApiError`` (401) when the header is missing or malformed.
    """
    if not authorization:
        raise unauthorized(MISSING_KEY)
    scheme, _, key = authorization.strip().partition(" ")
    key = key.strip()
    if scheme.lower() != BEARER or not is_well_formed(key):
        raise unauthorized(MALFORMED_KEY)
    return key


class KeyStore(Protocol):
    """Where keys resolve to principals."""

    async def resolve(self, key_hash: str) -> Principal | None:
        """Return the principal of a key hash, or None if no key has it."""
        ...


class PostgresKeyStore:
    """Resolve keys against ``billing`` through an asyncpg pool."""

    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool

    async def resolve(self, key_hash: str) -> Principal | None:
        """Return the principal of a key hash, or None if no key has it."""
        row = await self._pool.fetchrow(_RESOLVE, key_hash)
        if row is None:
            return None
        plan = PlanLimits(
            plan_id=row["plan_id"],
            name=row["plan_name"],
            requests_per_second=float(row["requests_per_second"]),
            burst=int(row["burst"]),
            records_per_month=row["records_per_month"],
            exports_per_month=row["exports_per_month"],
            snapshots=bool(row["snapshots"]),
            history=bool(row["history"]),
            tier=row["tier"],
        )
        return Principal(
            key_id=int(row["key_id"]),
            display_prefix=row["display_prefix"],
            account_id=int(row["account_id"]),
            account_name=row["account_name"],
            plan=plan,
            revoked=bool(row["revoked"]),
        )


class Authenticator:
    """Turn an Authorization header into a principal, or raise a 401.

    Resolved keys are cached by hash for ``cache_seconds``. Unknown keys are
    remembered for ``miss_seconds`` (at most ``MAX_MISSES`` of them), so
    repeating a bad key does not reach the store; a newly created key has a
    hash nobody presented before, so it works at once. At most
    ``max_lookups`` store lookups run at a time, so a flood of distinct bad
    keys queues here instead of taking the whole database pool. ``clock`` is a
    monotonic clock in seconds.
    """

    def __init__(
        self,
        store: KeyStore,
        cache_seconds: float = MAX_CACHE_SECONDS,
        clock: Callable[[], float] = time.monotonic,
        *,
        miss_seconds: float = MISS_SECONDS,
        max_lookups: int = MAX_LOOKUPS,
    ) -> None:
        if not 0 <= cache_seconds <= MAX_CACHE_SECONDS:
            msg = f"cache_seconds must be between 0 and {MAX_CACHE_SECONDS}"
            raise ValueError(msg)
        self._store = store
        self._ttl = cache_seconds
        self._miss_ttl = miss_seconds
        self._clock = clock
        self._cache: dict[str, tuple[float, Principal]] = {}
        self._misses: dict[str, float] = {}
        self._lookups = asyncio.Semaphore(max_lookups)

    async def authenticate(self, authorization: str | None) -> Principal:
        """Return the principal of a header value; raise a 401 ``ApiError``."""
        key_hash = hash_key(bearer_key(authorization))
        principal = await self._principal(key_hash)
        if principal is None:
            raise unauthorized(UNKNOWN_KEY)
        if principal.revoked:
            raise unauthorized(REVOKED_KEY)
        return principal

    async def _principal(self, key_hash: str) -> Principal | None:
        now = self._clock()
        cached = self._cache.get(key_hash)
        if cached is not None and cached[0] > now:
            return cached[1]
        if self._misses.get(key_hash, now) > now:
            return None
        async with self._lookups:
            principal = await self._store.resolve(key_hash)
        if principal is None:
            self._cache.pop(key_hash, None)
            if len(self._misses) >= MAX_MISSES:
                self._misses.clear()
            self._misses[key_hash] = now + self._miss_ttl
        else:
            self._misses.pop(key_hash, None)
            self._cache[key_hash] = (now + self._ttl, principal)
        return principal


async def create_key(
    connection: DbConnection,
    account: str,
    plan: str,
    environment: Environment = "live",
) -> IssuedKey:
    """Create a key for an account, creating the account on ``plan`` if new.

    Raises ``KeyIssueError`` if the plan does not exist or the account exists on
    another plan: changing a plan is an explicit ``UPDATE``, not a side effect
    of issuing a key.
    """
    key = generate_key(environment)
    async with connection.transaction():
        if await connection.fetchval(_PLAN_EXISTS, plan) is None:
            msg = f"unknown plan {plan!r}"
            raise KeyIssueError(msg)
        row = await connection.fetchrow(_FIND_ACCOUNT, account)
        if row is None:
            account_id = int(await connection.fetchval(_CREATE_ACCOUNT, account, plan))
        elif row["plan_id"] != plan:
            msg = f"account {account!r} is on plan {row['plan_id']!r}, not {plan!r}"
            raise KeyIssueError(msg)
        else:
            account_id = int(row["id"])
        shown = display_prefix(key)
        key_id = int(
            await connection.fetchval(_CREATE_KEY, account_id, shown, hash_key(key))
        )
    return IssuedKey(key, key_id, account_id, account, plan, shown)
