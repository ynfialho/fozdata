"""The API the ``api_route`` executor calls: this repository's, in process.

It opens the configured Postgres and Valkey, applies the billing migrations,
issues a key for the ``foz-verify`` account on the ``scale`` plan and calls
the application through ASGI, so a check exercises the real routes, access
control and metering without a server. The sync lag is zero: nothing writes
gold while a check runs. The application's lifespan runs in one task for the
whole run, so what it starts (the MCP session manager) is up for every check.
On exit the lifespan ends, the key is revoked and the run's Redis keys are
deleted.
"""

import asyncio
import time
import uuid
from collections.abc import Generator, Mapping, MutableMapping
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from typing import Any

from fastapi import FastAPI
from foz_api.core.auth import create_key
from foz_api.core.cold import ColdReader
from foz_api.core.query import DatasetAccess
from foz_api.core.routing import SyncFeeds
from foz_api.http.app import (
    Connections,
    build_services,
    close_connections,
    create_app,
    open_connections,
)
from foz_api.http.server import install_routes
from foz_api.settings import ApiSettings
from foz_common.clock import zone_of
from foz_common.settings import Settings
from foz_datasets.registry import load_registry

from foz_cli.verify.context import ApiClient, ApiReply

ACCOUNT = "foz-verify"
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
    lifespan: asyncio.Task[None] | None = None
    stop: asyncio.Event | None = None
    cold: ColdReader | None = None

    def request(
        self,
        method: str,
        target: str,
        body: bytes = b"",
        headers: Mapping[str, str] | None = None,
    ) -> ApiReply:
        """Call the application and time the call."""
        return self.loop.run_until_complete(
            self._call(method, target, body, headers or {})
        )

    async def _call(
        self, method: str, target: str, body: bytes, headers: Mapping[str, str]
    ) -> ApiReply:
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
            "headers": [
                (b"authorization", f"Bearer {self.key}".encode()),
                *((n.lower().encode(), v.encode()) for n, v in headers.items()),
            ],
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
                return {"type": "http.request", "body": body, "more_body": False}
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
        """End the lifespan, then always revoke, clear and close."""
        try:
            await self._stop_lifespan()
        finally:
            try:
                if self.cold is not None:
                    await self.cold.close()
            finally:
                await self._release()

    async def _stop_lifespan(self) -> None:
        if self.lifespan is not None and self.stop is not None:
            self.stop.set()
            await self.lifespan

    async def _release(self) -> None:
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


async def hold_lifespan(
    app: FastAPI, ready: asyncio.Future[None], stop: asyncio.Event
) -> None:
    """Run the app's lifespan in this task until ``stop``; ``ready`` marks start.

    A failure before ``ready`` is set on it. Cancellation and other
    non-``Exception`` errors are raised again as well.
    """
    try:
        async with app.router.lifespan_context(app):
            if not ready.done():
                ready.set_result(None)
            await stop.wait()
    except BaseException as error:
        started = ready.done()
        if not started:
            ready.set_exception(error)
        if started or not isinstance(error, Exception):
            raise


async def _end_lifespan(lifespan: asyncio.Task[None]) -> None:
    lifespan.cancel()
    with suppress(asyncio.CancelledError, Exception):
        await lifespan


async def open_local_api(loop: asyncio.AbstractEventLoop) -> LocalApi:
    settings = Settings.load()
    base = ApiSettings.load()
    prefix = f"{base.redis_prefix}verify:{uuid.uuid4().hex[:12]}:"
    api = base.model_copy(update={"redis_prefix": prefix, "sync_lag_seconds": 0})
    connections = await open_connections(settings, api)
    services = build_services(connections, settings, api)
    lifespan: asyncio.Task[None] | None = None
    try:
        app = create_app(services, problem_base=api.problem_base)
        registry = load_registry()
        install_routes(app, registry)
        access = DatasetAccess(connections.pool, registry, 0)
        cold = ColdReader(settings)
        app.state.datasets = access
        app.state.feeds = SyncFeeds(access, cold, zone_of(settings.timezone))
        ready: asyncio.Future[None] = loop.create_future()
        stop = asyncio.Event()
        lifespan = asyncio.create_task(hold_lifespan(app, ready, stop))
        await ready
        async with connections.pool.acquire() as connection:
            issued = await create_key(connection, ACCOUNT, PLAN, "test")
    except BaseException:
        try:
            if lifespan is not None:
                await _end_lifespan(lifespan)
        finally:
            await close_connections(connections, services.meter)
        raise
    return LocalApi(
        app, connections, issued.key, issued.key_id, prefix, loop, lifespan, stop, cold
    )


@contextmanager
def local_api() -> Generator[ApiClient]:
    """Yield a client over this repository's API; close everything after."""
    loop = asyncio.new_event_loop()
    try:
        client = loop.run_until_complete(open_local_api(loop))
        try:
            yield client
        finally:
            loop.run_until_complete(client.close())
    finally:
        loop.close()
