"""Opening the asyncpg connections the commands use."""

import asyncpg
from foz_common.errors import FozError
from foz_common.settings import POSTGRES_SCHEMES, require_url

DATABASE_VARIABLE = "FOZ_DATABASE_URL"


class PostgresUnavailableError(FozError):
    """Postgres could not be reached or refused the connection."""


def _reason(error: BaseException) -> str:
    lines = str(error).strip().splitlines()
    return lines[0] if lines else type(error).__name__


def _unavailable(error: BaseException) -> PostgresUnavailableError:
    return PostgresUnavailableError(f"cannot connect to Postgres: {_reason(error)}")


CONNECT_ERRORS = (OSError, TimeoutError, asyncpg.PostgresError, asyncpg.InterfaceError)


def _checked(dsn: str) -> str:
    return require_url(DATABASE_VARIABLE, dsn, POSTGRES_SCHEMES)


async def connect(dsn: str) -> "asyncpg.Connection[asyncpg.Record]":
    """Open a connection; any failure to reach or enter Postgres is a FozError.

    A malformed DSN is a ConfigurationError that names only the variable: the
    driver's own message quotes part of the password.
    """
    checked = _checked(dsn)
    try:
        return await asyncpg.connect(checked)
    except CONNECT_ERRORS as error:
        raise _unavailable(error) from None


async def create_pool(
    dsn: str, *, min_size: int, max_size: int
) -> "asyncpg.Pool[asyncpg.Record]":
    """Open a pool; any failure to reach or enter Postgres is a FozError."""
    checked = _checked(dsn)
    try:
        return await asyncpg.create_pool(checked, min_size=min_size, max_size=max_size)
    except CONNECT_ERRORS as error:
        raise _unavailable(error) from None
