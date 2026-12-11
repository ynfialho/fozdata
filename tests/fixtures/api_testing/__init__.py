"""Test helpers for lume_api: a scratch billing database, Redis, an ASGI caller.

Postgres and Valkey are the docker compose services. Each test session gets
its own database (``lume_api_<hex>``) and each test its own Redis key prefix,
so parallel worktrees and test runs never share state. Like the bronze tests,
these skip locally when a service is down and fail in CI.
"""

import asyncio
import json
import os
import uuid
from collections.abc import Awaitable, Callable, Generator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg
import pytest
import redis
from fake_source.database import LOCAL_HOSTS, connect_postgres, database_url
from lume_api.migrations import migrate
from lume_common.settings import Settings
from psycopg import sql
from redis.asyncio import Redis

ASGIApp = Any
_DELETE_PREFIX = """
local keys = redis.call('KEYS', ARGV[1])
for _, key in ipairs(keys) do redis.call('DEL', key) end
return #keys
"""


def fail_or_skip(message: str) -> None:
    """Fail in CI, skip locally."""
    if os.environ.get("CI") == "true":
        pytest.fail(message)
    pytest.skip(message)


@contextmanager
def scratch_database() -> Generator[str]:
    """Create a migrated billing database; yield its URL; drop it after."""
    admin = connect_postgres()
    name = f"lume_api_{uuid.uuid4().hex[:12]}"
    with admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        url = urlunsplit(urlsplit(database_url())._replace(path=f"/{name}"))
        try:
            asyncio.run(_migrate(url))
            yield url
        finally:
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )


async def _migrate(url: str) -> None:
    connection = await asyncpg.connect(url)
    try:
        await migrate(connection)
    finally:
        await connection.close()


def valkey_url() -> str:
    """Return the local Valkey URL; skip, or fail in CI, if it is unreachable."""
    url = Settings.load(env_file=None).valkey_url
    if urlsplit(url).hostname not in LOCAL_HOSTS:
        pytest.fail(f"API tests only run against a local Valkey, not {url}")
    client = redis.from_url(url, socket_connect_timeout=2)
    try:
        client.get("lume:ping")
    except redis.ConnectionError as error:
        fail_or_skip(f"Valkey is unreachable (run docker compose up -d): {error}")
    finally:
        client.close()
    return url


def unique_prefix() -> str:
    """Return a Redis key prefix no other test uses."""
    return f"lume_test_{uuid.uuid4().hex[:12]}:"


async def delete_prefix(client: Redis, prefix: str) -> None:
    """Delete every Redis key under ``prefix``."""
    script = client.register_script(_DELETE_PREFIX)
    await script(args=[f"{prefix}*"])


@dataclass(frozen=True)
class Reply:
    """A response collected from an in-process ASGI call."""

    status: int
    headers: dict[str, str]
    body: bytes
    chunks: int = 0

    def json(self) -> Any:
        """Return the body parsed as JSON."""
        return json.loads(self.body)


async def call(
    app: ASGIApp,
    path: str,
    key: str | None = None,
    method: str = "GET",
    headers: Sequence[tuple[str, str]] = (),
) -> Reply:
    """Call an ASGI app in this process, with ``key`` as a bearer token."""
    return await _invoke(app, Target(path, key, method, headers), None)


async def post_json(app: ASGIApp, path: str, key: str, document: object) -> Reply:
    """POST ``document`` as JSON to an ASGI app, with ``key`` as a bearer token."""
    headers = [("content-type", "application/json")]
    body = json.dumps(document).encode()
    return await _invoke(app, Target(path, key, "POST", headers, body), None)


async def streamed(
    app: ASGIApp,
    path: str,
    key: str,
    headers: Sequence[tuple[str, str]],
    on_body: Callable[[], Awaitable[None]],
) -> Reply:
    """Call an app, running ``on_body`` before each body message is accepted.

    ``on_body`` can wait, to hold a stream open, or raise, to drop the client.
    """
    return await _invoke(app, Target(path, key, "GET", headers), on_body)


@dataclass(frozen=True)
class Target:
    path: str
    key: str | None
    method: str
    headers: Sequence[tuple[str, str]]
    body: bytes = b""


async def _invoke(
    app: ASGIApp,
    target: Target,
    on_body: Callable[[], Awaitable[None]] | None,
) -> Reply:
    path, key, method, headers = target.path, target.key, target.method, target.headers
    route, _, query = path.partition("?")
    sent = [*headers]
    if key is not None:
        sent.append(("authorization", f"Bearer {key}"))
    scope: dict[str, Any] = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": route,
        "raw_path": route.encode(),
        "query_string": query.encode(),
        "root_path": "",
        "headers": [(k.lower().encode(), v.encode()) for k, v in sent],
        "client": ("127.0.0.1", 50000),
        "server": ("testserver", 80),
    }
    messages: list[dict[str, Any]] = []

    finished = asyncio.Event()
    delivered = False

    async def receive() -> dict[str, Any]:
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": target.body, "more_body": False}
        await finished.wait()
        return {"type": "http.disconnect"}

    async def send(message: dict[str, Any]) -> None:
        if on_body is not None and message["type"] == "http.response.body":
            await on_body()
        messages.append(message)

    try:
        await app(scope, receive, send)
    except Exception:
        if not any(m["type"] == "http.response.start" for m in messages):
            raise
    finally:
        finished.set()
    start = next(m for m in messages if m["type"] == "http.response.start")
    body = b"".join(
        m.get("body", b"") for m in messages if m["type"] == "http.response.body"
    )
    found = {
        bytes(name).decode().lower(): bytes(value).decode()
        for name, value in start.get("headers", [])
    }
    chunks = sum(1 for m in messages if m["type"] == "http.response.body")
    return Reply(int(start["status"]), found, body, chunks)
