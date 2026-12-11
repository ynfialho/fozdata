"""The FastAPI application: access control around every route, and ``/v1/me``.

``AccessMiddleware`` runs before any route. It resolves the bearer key (401),
takes a token from the key's bucket (429), checks the monthly records quota
(402; not on ``/v1/me``, so a client can always see its usage) and adds the
``RateLimit-*`` headers to every response after the key resolves. Routes that
return records call :func:`charge`. Errors are RFC 9457 problem documents.

Run it with ``uvicorn lume_api.http.app:create_app_from_settings --factory``.
"""

import asyncio
import contextlib
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, MutableMapping
from dataclasses import dataclass
from typing import Any
from zoneinfo import ZoneInfo

import asyncpg
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import Response
from lume_common.settings import Settings
from redis.asyncio import Redis, from_url
from starlette.exceptions import HTTPException

from lume_api.core.auth import Authenticator, PostgresKeyStore, Principal
from lume_api.core.errors import (
    DEFAULT_PROBLEM_BASE,
    PROBLEM_CONTENT_TYPE,
    ApiError,
    Problem,
    from_status,
)
from lume_api.core.limits import Limiter, RedisLimiter
from lume_api.core.metering import Meter, MeterConfig
from lume_api.migrations import migrate
from lume_api.settings import ApiSettings

Scope = MutableMapping[str, Any]
Message = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[Message]]
Send = Callable[[Message], Awaitable[None]]
ASGIApp = Callable[[Scope, Receive, Send], Awaitable[None]]
PRINCIPAL = "principal"
ME_PATH = "/v1/me"
AUTHORIZATION = b"authorization"
INTERNAL_ERROR = 500
UNPROCESSABLE = 422
_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class Services:
    """What the HTTP layer calls into."""

    authenticator: Authenticator
    limiter: Limiter
    meter: Meter
    problem_base: str = DEFAULT_PROBLEM_BASE
    quota_exempt: frozenset[str] = frozenset({ME_PATH})


def problem_response(problem: Problem, base: str, instance: str = "") -> Response:
    """Return a problem as an ``application/problem+json`` response."""
    return Response(
        content=problem.body(base, instance),
        status_code=problem.status,
        media_type=PROBLEM_CONTENT_TYPE,
        headers=dict(problem.headers),
    )


async def _send_problem(send: Send, problem: Problem, base: str, path: str) -> None:
    body = problem.body(base, path)
    headers = [
        (b"content-type", PROBLEM_CONTENT_TYPE.encode()),
        (b"content-length", str(len(body)).encode()),
        *((name.lower().encode(), value.encode()) for name, value in problem.headers),
    ]
    await send(
        {"type": "http.response.start", "status": problem.status, "headers": headers}
    )
    await send({"type": "http.response.body", "body": body})


def route_path(scope: Scope) -> str:
    """Return the request path without the root path and a trailing slash."""
    path = str(scope.get("path", ""))
    root = str(scope.get("root_path", ""))
    if root and path.startswith(root):
        path = path[len(root) :]
    return path.rstrip("/") or "/"


def _authorization(scope: Scope) -> str | None:
    for name, value in scope.get("headers", ()):
        if name == AUTHORIZATION:
            return bytes(value).decode("latin-1")
    return None


class AccessMiddleware:
    """Authenticate, rate limit and check the quota of every HTTP request."""

    def __init__(self, app: ASGIApp, services: Callable[[], Services]) -> None:
        self._app = app
        self._services = services

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Admit the request, or answer it with a problem."""
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        services = self._services()
        path = str(scope.get("path", ""))
        route = route_path(scope)
        try:
            principal = await services.authenticator.authenticate(_authorization(scope))
            decision = await services.limiter.acquire(principal.key_id, principal.plan)
            decision.enforce()
            if route not in services.quota_exempt:
                await services.meter.enforce_quota(principal, decision.headers())
        except ApiError as error:
            await _send_problem(send, error.problem, services.problem_base, path)
            return
        scope.setdefault("state", {})[PRINCIPAL] = principal
        extra = [
            (name.lower().encode(), value.encode())
            for name, value in decision.headers()
        ]

        started = False

        async def send_with_limits(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                started = True
                message["headers"] = [*message.get("headers", ()), *extra]
            await send(message)

        try:
            await self._app(scope, receive, send_with_limits)
        except Exception as error:
            if not started:
                problem = problem_for(error)
                limited = Problem(
                    problem.status,
                    problem.slug,
                    problem.detail,
                    headers=(*problem.headers, *decision.headers()),
                )
                await _send_problem(send, limited, services.problem_base, path)
            raise


def principal_of(request: Request) -> Principal:
    """Return the principal ``AccessMiddleware`` admitted the request for."""
    principal: Principal = getattr(request.state, PRINCIPAL)
    return principal


def services_of(request: Request) -> Services:
    """Return the services of the application serving the request."""
    services: Services = request.app.state.services
    return services


async def charge(request: Request, records: int) -> None:
    """Meter ``records`` returned to the request's account."""
    await services_of(request).meter.add(principal_of(request).account_id, records)


async def me(request: Request) -> dict[str, Any]:
    """Return the caller's account, plan, limits and usage this month."""
    principal = principal_of(request)
    usage = await services_of(request).meter.usage(principal)
    plan = principal.plan
    return {
        "account": {"id": principal.account_id, "name": principal.account_name},
        "key": {"id": principal.key_id, "prefix": principal.display_prefix},
        "plan": {"id": plan.plan_id, "name": plan.name},
        "limits": {
            "requests_per_second": plan.requests_per_second,
            "burst": plan.burst,
            "records_per_month": plan.records_per_month,
            "exports_per_month": plan.exports_per_month,
            "snapshots": plan.snapshots,
        },
        "usage": {
            "month": usage.month,
            "records": usage.records,
            "records_remaining": usage.remaining,
        },
    }


def problem_for(error: Exception) -> Problem:
    """Return the problem document of any error a route raised."""
    if isinstance(error, ApiError):
        return error.problem
    if isinstance(error, HTTPException):
        generic = from_status(error.status_code, str(error.detail))
        headers = tuple((error.headers or {}).items())
        return Problem(generic.status, generic.slug, generic.detail, headers=headers)
    if isinstance(error, RequestValidationError):
        errors = [
            {"loc": list(item.get("loc", ())), "msg": str(item.get("msg", ""))}
            for item in error.errors()
        ]
        return Problem(
            UNPROCESSABLE,
            "invalid-request",
            "The request parameters are invalid.",
            extensions={"errors": errors},
        )
    return from_status(INTERNAL_ERROR, "An unexpected error occurred.")


def _install_error_handlers(app: FastAPI, base: str) -> None:
    async def handle(request: Request, error: Exception) -> Response:
        return problem_response(problem_for(error), base, request.url.path)

    for kind in (ApiError, HTTPException, RequestValidationError, Exception):
        app.add_exception_handler(kind, handle)


def create_app(
    services: Services | None = None,
    lifespan: Callable[[FastAPI], contextlib.AbstractAsyncContextManager[None]]
    | None = None,
    problem_base: str = DEFAULT_PROBLEM_BASE,
) -> FastAPI:
    """Return the API over ``services``, or over those ``lifespan`` sets.

    A lifespan that opens connections stores its services in
    ``app.state.services`` before the first request.
    """
    app = FastAPI(
        title="Lumescope API",
        version="0.0.0",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    if services is not None:
        app.state.services = services

    def current() -> Services:
        ready: Services = app.state.services
        return ready

    _install_error_handlers(app, problem_base)
    app.add_middleware(AccessMiddleware, services=current)
    app.add_api_route(ME_PATH, me, methods=["GET"])
    return app


async def flush_forever(meter: Meter, interval: float, stop: asyncio.Event) -> None:
    """Flush metered usage every ``interval`` seconds until ``stop`` is set.

    Stopping waits for a running flush instead of cancelling it.
    """
    while not stop.is_set():
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), interval)
        if stop.is_set():
            return
        try:
            await meter.flush()
        except Exception:
            _LOG.exception("usage flush failed")


@dataclass(frozen=True)
class Connections:
    """The pool and Redis client a running API owns."""

    pool: asyncpg.Pool
    redis: Redis


async def open_connections(settings: Settings, api: ApiSettings) -> Connections:
    """Open the Postgres pool, apply billing migrations and open Redis."""
    pool = await asyncpg.create_pool(
        settings.database_url, min_size=api.pool_min_size, max_size=api.pool_max_size
    )
    try:
        async with pool.acquire() as connection:
            await migrate(connection)
    except BaseException:
        await pool.close()
        raise
    return Connections(pool, from_url(settings.valkey_url))


async def close_connections(connections: Connections, meter: Meter) -> None:
    """Flush the last usage, then close Redis and the pool, even if one fails."""
    try:
        await meter.flush()
    finally:
        try:
            await connections.redis.aclose()
        finally:
            await connections.pool.close()


def build_services(
    connections: Connections, settings: Settings, api: ApiSettings
) -> Services:
    """Return the services over open connections."""
    store = PostgresKeyStore(connections.pool)
    return Services(
        authenticator=Authenticator(store, cache_seconds=api.plan_cache_seconds),
        limiter=RedisLimiter(connections.redis, api.redis_prefix),
        meter=Meter(
            connections.redis,
            connections.pool,
            MeterConfig(api.redis_prefix, ZoneInfo(settings.timezone), api.upgrade_url),
        ),
        problem_base=api.problem_base,
    )


def create_app_from_settings() -> FastAPI:
    """Return the API configured by ``LUME_*`` and ``LUME_API_*`` settings."""
    settings = Settings.load()
    api = ApiSettings.load()

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        connections = await open_connections(settings, api)
        services = build_services(connections, settings, api)
        app.state.services = services
        app.state.connections = connections
        stop = asyncio.Event()
        flusher = asyncio.create_task(
            flush_forever(services.meter, api.flush_interval_seconds, stop)
        )
        try:
            yield
        finally:
            stop.set()
            try:
                await flusher
            finally:
                await close_connections(connections, services.meter)

    return create_app(lifespan=lifespan, problem_base=api.problem_base)
