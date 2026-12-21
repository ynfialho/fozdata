"""``foz_cli.connections``: every way of not getting into Postgres is a FozError."""

import asyncio
import socket
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
from foz_cli.connections import PostgresUnavailableError, connect, create_pool
from foz_common.settings import Settings

CANARY = "hunter2-database-password"


def dsn_with(**changes: str) -> str:
    parts = urlsplit(Settings.load(env_file=None).database_url)
    user = changes.get("user", parts.username or "")
    password = changes.get("password", parts.password or "")
    host = changes.get("host", parts.hostname or "")
    port = changes.get("port", str(parts.port or 5432))
    path = changes.get("path", parts.path)
    return urlunsplit(
        parts._replace(netloc=f"{user}:{password}@{host}:{port}", path=path)
    )


def closed_port() -> str:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return str(probe.getsockname()[1])


def refused(dsn: str) -> PostgresUnavailableError:
    with pytest.raises(PostgresUnavailableError) as caught:
        asyncio.run(connect(dsn))
    return caught.value


@pytest.mark.parametrize("host", ["localhost", "127.0.0.1"])
def test_an_unreachable_host_is_one_line_for_every_resolved_address(host: str) -> None:
    error = refused(dsn_with(host=host, port=closed_port(), password=CANARY))
    assert str(error).startswith("cannot connect to Postgres: ")
    assert "\n" not in str(error)
    assert CANARY not in str(error)


def test_the_pool_reports_it_the_same_way() -> None:
    dsn = dsn_with(host="localhost", port=closed_port(), password=CANARY)
    with pytest.raises(PostgresUnavailableError, match="cannot connect to Postgres"):
        asyncio.run(create_pool(dsn, min_size=1, max_size=2))


def test_an_unknown_database_is_one_line_without_the_password() -> None:
    error = refused(dsn_with(path="/no_such_database_foz63", password=CANARY))
    assert str(error).startswith("cannot connect to Postgres: ")
    assert CANARY not in str(error)
    assert "\n" not in str(error)


def failing_with(error: BaseException) -> Callable[..., Any]:
    async def fail(*_args: object, **_kwargs: object) -> None:
        raise error

    return fail


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (OSError("Multiple exceptions: [Errno 61] refused"), "Multiple exceptions"),
        (socket.gaierror(8, "nodename nor servname provided"), "nodename"),
        (TimeoutError(), "TimeoutError"),
        (
            asyncpg.InvalidPasswordError(
                'password authentication failed for user "foz"'
            ),
            "password authentication failed",
        ),
        (
            asyncpg.InvalidCatalogNameError('database "x" does not exist'),
            "does not exist",
        ),
        (
            asyncpg.TooManyConnectionsError("sorry, too many clients already"),
            "too many",
        ),
        (
            asyncpg.CannotConnectNowError("the database system is starting up"),
            "starting up",
        ),
        (asyncpg.InterfaceError("connection is closed"), "connection is closed"),
    ],
)
def test_each_failure_to_get_in_is_a_foz_error(
    monkeypatch: pytest.MonkeyPatch, error: BaseException, reason: str
) -> None:
    monkeypatch.setattr(asyncpg, "connect", failing_with(error))
    monkeypatch.setattr(asyncpg, "create_pool", failing_with(error))
    for opened in (
        connect("postgresql://x"),
        create_pool("postgresql://x", min_size=1, max_size=2),
    ):
        with pytest.raises(PostgresUnavailableError, match=reason):
            asyncio.run(opened)


def test_a_bug_is_not_converted(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(asyncpg, "connect", failing_with(ValueError("bug")))
    with pytest.raises(ValueError, match="bug"):
        asyncio.run(connect("postgresql://x"))
