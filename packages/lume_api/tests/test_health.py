"""Tests of the unauthenticated ``/healthz`` probe."""

import json
from collections.abc import AsyncGenerator
from http import HTTPStatus

import asyncpg
import pytest
from api_testing import call
from api_testing.stack import Stack
from fastapi import FastAPI
from lume_api.http import health
from lume_api.http.app import Connections
from lume_api.http.health import HEALTH_PATH, connections_ready, install_health
from redis.asyncio import from_url

pytestmark = pytest.mark.anyio

CLOSED_REDIS = "redis://127.0.0.1:1/0"


def probe_of(*, healthy: bool) -> health.Probe:
    async def probe() -> bool:
        return healthy

    return probe


@pytest.fixture
async def connected(billing_db: str, redis_url: str) -> AsyncGenerator[FastAPI]:
    pool = await asyncpg.create_pool(billing_db, min_size=1, max_size=2)
    redis = from_url(redis_url)
    app = FastAPI()
    app.state.connections = Connections(pool, redis)
    try:
        yield app
    finally:
        await redis.aclose()
        await pool.close()


async def test_healthy_probe_is_200_without_a_key(stack: Stack) -> None:
    install_health(stack.app, probe_of(healthy=True))
    reply = await call(stack.app, HEALTH_PATH)
    assert reply.status == HTTPStatus.OK
    assert reply.json() == {"status": "ok"}
    assert reply.headers["cache-control"] == "no-store"
    assert "ratelimit-limit" not in reply.headers


async def test_unhealthy_probe_is_503(stack: Stack) -> None:
    install_health(stack.app, probe_of(healthy=False))
    reply = await call(stack.app, HEALTH_PATH + "/")
    assert reply.status == HTTPStatus.SERVICE_UNAVAILABLE
    assert reply.json() == {"status": "unavailable"}


async def test_head_has_no_body(stack: Stack) -> None:
    install_health(stack.app, probe_of(healthy=True))
    reply = await call(stack.app, HEALTH_PATH, method="HEAD")
    assert reply.status == HTTPStatus.OK
    assert reply.body == b""


async def test_other_paths_still_need_a_key(stack: Stack) -> None:
    install_health(stack.app, probe_of(healthy=True))
    assert (await call(stack.app, "/v1/me")).status == HTTPStatus.UNAUTHORIZED
    post = await call(stack.app, HEALTH_PATH, method="POST")
    assert post.status == HTTPStatus.UNAUTHORIZED


async def test_ready_when_postgres_and_valkey_reply(connected: FastAPI) -> None:
    assert await connections_ready(connected)


async def test_not_ready_without_connections() -> None:
    assert not await connections_ready(FastAPI())


async def test_not_ready_when_valkey_is_down(connected: FastAPI) -> None:
    state: Connections = connected.state.connections
    down = from_url(CLOSED_REDIS)
    connected.state.connections = Connections(state.pool, down)
    try:
        assert not await connections_ready(connected, timeout=1)
    finally:
        await down.aclose()


async def test_default_probe_reads_the_app_connections(connected: FastAPI) -> None:
    install_health(connected)
    reply = await call(connected, HEALTH_PATH)
    assert reply.status == HTTPStatus.OK
    assert json.loads(reply.body) == {"status": "ok"}


def test_served_app_wraps_the_settings_app(monkeypatch: pytest.MonkeyPatch) -> None:
    built = FastAPI()
    monkeypatch.setattr(health, "create_app_from_settings", lambda: built)
    assert health.create_served_app() is built
    assert any(item.cls is health.HealthMiddleware for item in built.user_middleware)
