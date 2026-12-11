"""The API the ``api_route`` executor calls: this repository's, in process.

It opens the configured Postgres and Valkey, applies the billing migrations,
issues a key for the ``lume-verify`` account on the ``scale`` plan and calls
the application through ASGI, so a check exercises the real routes, access
control and metering without a server. The sync lag is zero: nothing writes
gold while a check runs. On exit the key is revoked and the run's Redis keys
are deleted.
"""

import asyncio
import time
import uuid
from collections.abc import Generator, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI
from lume_api.core.auth import create_key
from lume_api.core.query import DatasetAccess
from lume_api.http.app import (
    Connections,
    build_services,
    close_connections,
    create_app,
    open_connections,
)
from lume_api.http.server import install_routes
from lume_api.settings import ApiSettings
from lume_common.settings import Settings
from lume_datasets.registry import load_registry

from lume_cli.verify.context import ApiClient, ApiReply

ACCOUNT = "lume-verify"
PLAN = "scale"
DELETE_PREFIX = """
local keys = redis.call('KEYS', ARGV[1])
for _, key in ipairs(keys) do redis.call('DEL', key) end
return #keys
"""


@dataclass
class LocalApi:
    """An application over open connections, and the key it is called with."""

    app: FastAPI
    connections: Connections
    key: str
    key_id: int
    prefix: str
    loop: asyncio.AbstractEventLoop

    def request(self, method: str, target: str) -> ApiReply:
        """Call the application and time the call."""
        return self.loop.run_until_complete(self._call(method, target))

    async def _call(self, method: str, target: str) -> ApiReply:
        path, _, query = target.partition("?")
        scope: dict[str, Any] = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": method,
            "scheme": "http",
            "path": path,
            "raw_path": path.encode(),
            "query_string": query.encode(),
            "root_path": "",
            "headers": [(b"authorization", f"Bearer {self.key}".encode())],
            "client": ("127.0.0.1", 50000),
            "server": ("verify", 80),
        }
        finished = asyncio.Event()
        delivered = False
        status = 500
        chunks: list[bytes] = []

        async def receive() -> MutableMapping[str, Any]:
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": b"", "more_body": False}
            await finished.wait()
            return {"type": "http.disconnect"}

        async def send(message: MutableMapping[str, Any]) -> None:
            nonlocal status
            if message["type"] == "http.response.start":
                status = int(message["status"])
            else:
                chunks.append(bytes(message.get("body", b"")))

        started = time.perf_counter()
        try:
            await self.app(scope, receive, send)
        finally:
            finished.set()
        return ApiReply(status, b"".join(chunks), time.perf_counter() - started)

    async def close(self) -> None:
        """Revoke the key, clear this run's counters, close the connections."""
        services = self.app.state.services
        try:
            await self.connections.pool.execute(
                "UPDATE billing.api_keys SET revoked_at = now() WHERE id = $1",
                self.key_id,
            )
            await services.meter.flush()
            script = self.connections.redis.register_script(DELETE_PREFIX)
            await script(args=[f"{self.prefix}*"])
        finally:
            await close_connections(self.connections, services.meter)


async def _open(loop: asyncio.AbstractEventLoop) -> LocalApi:
    settings = Settings.load()
    base = ApiSettings.load()
    prefix = f"{base.redis_prefix}verify:{uuid.uuid4().hex[:12]}:"
    api = base.model_copy(update={"redis_prefix": prefix, "sync_lag_seconds": 0})
    connections = await open_connections(settings, api)
    services = build_services(connections, settings, api)
    try:
        app = create_app(services, problem_base=api.problem_base)
        registry = load_registry()
        install_routes(app, registry)
        app.state.datasets = DatasetAccess(connections.pool, registry, 0)
        async with connections.pool.acquire() as connection:
            issued = await create_key(connection, ACCOUNT, PLAN, "test")
    except BaseException:
        await close_connections(connections, services.meter)
        raise
    return LocalApi(app, connections, issued.key, issued.key_id, prefix, loop)


@contextmanager
def local_api() -> Generator[ApiClient]:
    """Yield a client over this repository's API; close everything after."""
    loop = asyncio.new_event_loop()
    try:
        client = loop.run_until_complete(_open(loop))
        try:
            yield client
        finally:
            loop.run_until_complete(client.close())
    finally:
        loop.close()
