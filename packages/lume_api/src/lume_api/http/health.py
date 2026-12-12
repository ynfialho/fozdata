"""``GET /healthz``: an unauthenticated readiness probe for the platform.

The probe sits in front of ``AccessMiddleware``, so it needs no API key and is
never rate limited or metered. It answers 200 when Postgres and Valkey reply
within a short timeout and 503 otherwise. It is not part of the OpenAPI
document. Run the deployed API with
``uvicorn lume_api.http.health:create_served_app --factory``.
"""

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from functools import partial

from fastapi import FastAPI

from lume_api.http.app import ASGIApp, Connections, Receive, Scope, Send, route_path
from lume_api.http.server import create_app_from_settings

HEALTH_PATH = "/healthz"
CHECK_TIMEOUT_SECONDS = 2.0
OK = 200
UNAVAILABLE = 503
PROBE_KEY = "healthz:probe"
PROBE_METHODS = frozenset({"GET", "HEAD"})
_LOG = logging.getLogger(__name__)

Probe = Callable[[], Awaitable[bool]]


class HealthMiddleware:
    """Answer ``GET /healthz`` before any other middleware sees the request."""

    def __init__(self, app: ASGIApp, probe: Probe) -> None:
        self._app = app
        self._probe = probe

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Answer the probe, or pass the request on."""
        if (
            scope["type"] != "http"
            or route_path(scope) != HEALTH_PATH
            or scope.get("method") not in PROBE_METHODS
        ):
            await self._app(scope, receive, send)
            return
        healthy = await self._probe()
        status = OK if healthy else UNAVAILABLE
        body = json.dumps({"status": "ok" if healthy else "unavailable"}).encode()
        headers = [
            (b"content-type", b"application/json"),
            (b"content-length", str(len(body)).encode()),
            (b"cache-control", b"no-store"),
        ]
        await send(
            {"type": "http.response.start", "status": status, "headers": headers}
        )
        payload = b"" if scope.get("method") == "HEAD" else body
        await send({"type": "http.response.body", "body": payload})


async def connections_ready(
    app: FastAPI, timeout: float = CHECK_TIMEOUT_SECONDS
) -> bool:
    """Return whether the app's Postgres pool and Valkey client both reply."""
    connections: Connections | None = getattr(app.state, "connections", None)
    if connections is None:
        return False
    try:
        async with asyncio.timeout(timeout):
            await connections.pool.fetchval("SELECT 1")
            await connections.redis.get(PROBE_KEY)
    except Exception:
        _LOG.warning("health check failed", exc_info=True)
        return False
    return True


def install_health(app: FastAPI, probe: Probe | None = None) -> None:
    """Put the health probe in front of every other middleware of ``app``."""
    app.add_middleware(HealthMiddleware, probe=probe or partial(connections_ready, app))


def create_served_app() -> FastAPI:
    """Return the API configured from settings, with ``/healthz`` in front."""
    app = create_app_from_settings()
    install_health(app)
    return app
