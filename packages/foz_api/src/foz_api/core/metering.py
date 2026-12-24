"""Metering: records returned per account, per day and per month.

Each metered response adds its record count to Redis counters: a running
total for the month, which the quota check reads, and a pending count per
account and day. ``flush`` moves the pending counts into
``billing.usage_daily`` (a job runs it every minute). Days and months follow
the configured timezone.

If the month total is missing from Redis (a restart, or a new month), it is
seeded from ``billing.usage_daily`` on the next read.
"""

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta, tzinfo

import asyncpg
from foz_common.clock import local_date
from redis.asyncio import Redis

from foz_api.core.auth import Principal
from foz_api.core.errors import quota_exceeded

COUNTER_TTL = timedelta(days=40)
_MONTH_TOTAL = """
SELECT coalesce(sum(records), 0) FROM billing.usage_daily
WHERE account_id = $1 AND day >= $2 AND day < $3
"""
_UPSERT = """
INSERT INTO billing.usage_daily (account_id, day, records) VALUES ($1, $2, $3)
ON CONFLICT (account_id, day) DO UPDATE
SET records = billing.usage_daily.records + excluded.records, updated_at = now()
"""
_LOG = logging.getLogger(__name__)


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


def month_bounds(day: date) -> tuple[date, date]:
    """Return the first day of ``day``'s month and of the next month."""
    first = day.replace(day=1)
    following = (first + timedelta(days=32)).replace(day=1)
    return first, following


@dataclass(frozen=True)
class Usage:
    """An account's records this month against its plan's quota."""

    month: str
    records: int
    quota: int | None

    @property
    def remaining(self) -> int | None:
        """Return the records left this month, or None if unlimited."""
        return None if self.quota is None else max(0, self.quota - self.records)


@dataclass(frozen=True)
class MeterConfig:
    """Where counters live and how usage is reported."""

    prefix: str
    timezone: tzinfo
    upgrade_url: str


@dataclass(frozen=True)
class Pending:
    """Records not yet written to ``billing.usage_daily``."""

    account_id: int
    day: date
    records: int


class Meter:
    """Count records per account in Redis and flush them to Postgres."""

    def __init__(
        self,
        client: Redis,
        pool: asyncpg.Pool,
        config: MeterConfig,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._client = client
        self._pool = pool
        self._prefix = config.prefix
        self._timezone = config.timezone
        self._upgrade_url = config.upgrade_url
        self._clock = clock

    def today(self) -> date:
        """Return today in the metering timezone."""
        return local_date(self._clock(), self._timezone)

    def month_key(self, account_id: int, day: date) -> str:
        """Return the Redis key of an account's running month total."""
        return f"{self._prefix}usage:month:{account_id}:{day:%Y-%m}"

    def pending_key(self, account_id: int, day: date) -> str:
        """Return the Redis key of an account's unflushed records for a day."""
        return f"{self._prefix}usage:pending:{account_id}:{day.isoformat()}"

    @property
    def dirty_key(self) -> str:
        """Return the Redis set of ``<account_id>:<day>`` with pending records."""
        return f"{self._prefix}usage:dirty"

    async def add(self, account_id: int, records: int) -> None:
        """Count ``records`` returned to an account today."""
        if records <= 0:
            return
        day = self.today()
        await self._seed_month(account_id, day)
        await self._increment(account_id, day, records, month=True)

    async def month_records(self, account_id: int) -> int:
        """Return the records counted for an account this month."""
        day = self.today()
        value = await self._client.get(self.month_key(account_id, day))
        if value is None:
            return await self._seed_month(account_id, day)
        return int(value)

    async def _seed_month(self, account_id: int, day: date) -> int:
        key = self.month_key(account_id, day)
        value = await self._client.get(key)
        if value is not None:
            return int(value)
        first, following = month_bounds(day)
        stored = await self._pool.fetchval(_MONTH_TOTAL, account_id, first, following)
        await self._client.set(key, int(stored), nx=True, ex=COUNTER_TTL)
        return int(await self._client.get(key) or 0)

    async def usage(self, principal: Principal) -> Usage:
        """Return an account's usage this month against its plan."""
        records = await self.month_records(principal.account_id)
        return Usage(f"{self.today():%Y-%m}", records, principal.plan.records_per_month)

    async def within_quota(self, principal: Principal, size: int) -> int:
        """Return ``size``, or what is left of the month's quota if that is less."""
        remaining = (await self.usage(principal)).remaining
        return size if remaining is None else max(1, min(size, remaining))

    async def enforce_quota(
        self, principal: Principal, headers: tuple[tuple[str, str], ...] = ()
    ) -> None:
        """Raise a 402 ``ApiError`` if the account spent its monthly quota."""
        quota = principal.plan.records_per_month
        if quota is None:
            return
        used = await self.month_records(principal.account_id)
        if used >= quota:
            raise quota_exceeded(used, quota, self._upgrade_url, headers)

    async def flush(self) -> list[Pending]:
        """Move pending counts into ``billing.usage_daily``; return what moved.

        A member is removed from the dirty set before its counter is taken,
        so a concurrent ``add`` marks it dirty again. If writing to Postgres
        fails, the counts go back to Redis. The work is shielded from
        cancellation: cancelling the caller lets the flush finish, so counts
        already taken from Redis are never dropped.
        """
        return await asyncio.shield(self._flush())

    async def _flush(self) -> list[Pending]:
        members = [
            _text(member) for member in await self._client.smembers(self.dirty_key)
        ]
        if not members:
            return []
        async with self._client.pipeline(transaction=False) as pipe:
            for member in members:
                account, day = _parse_member(member)
                pipe.srem(self.dirty_key, member)
                pipe.getdel(self.pending_key(account, day))
            replies = await pipe.execute()
        pending = [
            Pending(*_parse_member(member), int(_text(value)))
            for member, value in zip(members, replies[1::2], strict=True)
            if value is not None and int(_text(value)) > 0
        ]
        if not pending:
            return []
        try:
            async with self._pool.acquire() as connection:
                await connection.executemany(
                    _UPSERT, [(p.account_id, p.day, p.records) for p in pending]
                )
        except BaseException:
            _LOG.exception("usage flush failed; returning counts to Redis")
            for item in pending:
                await self._increment(item.account_id, item.day, item.records)
            raise
        return pending

    async def _increment(
        self, account_id: int, day: date, records: int, *, month: bool = False
    ) -> None:
        pending = self.pending_key(account_id, day)
        async with self._client.pipeline(transaction=False) as pipe:
            pipe.incrby(pending, records)
            pipe.expire(pending, COUNTER_TTL)
            if month:
                total = self.month_key(account_id, day)
                pipe.incrby(total, records)
                pipe.expire(total, COUNTER_TTL)
            pipe.sadd(self.dirty_key, f"{account_id}:{day.isoformat()}")
            await pipe.execute()


def _text(value: object) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


def _parse_member(member: str) -> tuple[int, date]:
    account, _, day = member.partition(":")
    return int(account), date.fromisoformat(day)
