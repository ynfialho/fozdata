"""Opening the asyncpg connections the commands use."""

import asyncpg
from foz_common.errors import FozError


class PostgresUnavailableError(FozError):
    """Postgres could not be reached or refused the connection."""


def _reason(error: BaseException) -> str:
    lines = str(error).strip().splitlines()
    return lines[0] if lines else type(error).__name__


def _unavailable(error: BaseException) -> PostgresUnavailableError:
    return PostgresUnavailableError(f"cannot connect to Postgres: {_reason(error)}")


CONNECT_ERRORS = (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError)


async def connect(dsn: str) -> "asyncpg.Connection[asyncpg.Record]":
    """Open a connection; any failure to reach or enter Postgres is a FozError."""
    try:
        return await asyncpg.connect(dsn)
    except CONNECT_ERRORS as error:
        raise _unavailable(error) from error


async def create_pool(
    dsn: str, *, min_size: int, max_size: int
) -> "asyncpg.Pool[asyncpg.Record]":
    """Open a pool; any failure to reach or enter Postgres is a FozError."""
    try:
        return await asyncpg.create_pool(dsn, min_size=min_size, max_size=max_size)
    except CONNECT_ERRORS as error:
        raise _unavailable(error) from error
