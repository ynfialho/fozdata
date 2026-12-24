"""The ``api_route`` executor: status, time, record count and schema checks."""

import asyncio
import json
from collections.abc import AsyncGenerator, Generator, Mapping
from contextlib import (
    AbstractContextManager,
    asynccontextmanager,
    contextmanager,
    nullcontext,
)
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import asyncpg
import click
import pytest
from fastapi import FastAPI
from foz_api.http.app import Connections
from foz_cli.main import build_cli
from foz_cli.verify import local_api as local_api_module
from foz_cli.verify.api_route import check
from foz_cli.verify.context import (
    FAILED,
    PASSED,
    ApiClient,
    ApiReply,
    Context,
    SharedApi,
    no_api,
)
from foz_cli.verify.local_api import LocalApi, hold_lifespan
from foz_cli.verify.schema import ApiRouteItem
from foz_datasets.registry import load_registry
from foz_ingest.manifest import Lake
from foz_ingest.registry import Registry
from psycopg import Connection
from redis.asyncio import Redis

HTTP_OK = 200
FIELDS = list(load_registry().get("awards").fields)
SYNC = {"updated_at": "x", "row_id": 1, "deleted_at": None}
ROW = {**dict.fromkeys(FIELDS), **SYNC}
POOL_REFUSED = "the pool refused the revoke"
START_FAILED = "lifespan failed to start"
STOP_FAILED = "lifespan failed to stop"
STARTUP_FAILED = "lifespan failed on startup"


class Canned:
    def __init__(self, reply: ApiReply) -> None:
        self.reply = reply
        self.sent: list[tuple[str, str, bytes, dict[str, str]]] = []

    def request(
        self,
        method: str,
        target: str,
        body: bytes = b"",
        headers: Mapping[str, str] | None = None,
    ) -> ApiReply:
        self.sent.append((method, target, body, dict(headers or {})))
        return self.reply


def run(
    expect: str, reply: ApiReply, extra: Mapping[str, object] | None = None
) -> tuple[str, str]:
    return run_with(expect, Canned(reply), extra)


def run_with(
    expect: str, client: Canned, extra: Mapping[str, object] | None = None
) -> tuple[str, str]:
    item = ApiRouteItem.model_validate(
        {
            "id": "api.t",
            "kind": "api_route",
            "request": "GET /v1/datasets/awards",
            "expect": json.loads(expect),
            **(extra or {}),
        }
    )

    def api() -> AbstractContextManager[ApiClient]:
        return nullcontext(client)

    def unused_lake() -> Lake:
        raise AssertionError

    def unused_database() -> Connection[Any]:
        raise AssertionError

    context = Context(
        build_cli(load=lambda: Registry(sources={})),
        Registry(sources={}),
        unused_lake,
        unused_database,
        api=api,
    )
    outcome = check(item, context)
    return outcome.status, " | ".join(outcome.reasons)


def body(*rows: Mapping[str, object]) -> bytes:
    return json.dumps({"data": list(rows)}).encode()


def test_a_matching_reply_passes() -> None:
    expect = '{"status": 200, "max_ms": 300, "schema": "awards", "min_records": 1}'
    assert run(expect, ApiReply(200, body(ROW), 0.01)) == (PASSED, "")


@pytest.mark.parametrize(
    ("expect", "reply", "reason"),
    [
        ('{"status": 200}', ApiReply(403, b"{}", 0.0), "status 403, expected 200"),
        ('{"max_ms": 10}', ApiReply(200, b"{}", 0.5), "took 500 ms, over 10 ms"),
        (
            '{"min_records": 2}',
            ApiReply(200, body(ROW), 0.0),
            "1 records, expected at least 2",
        ),
        (
            '{"schema": "awards"}',
            ApiReply(200, body({**ROW, "internal_note": "x"}), 0.0),
            "fields outside awards",
        ),
        (
            '{"schema": "awards"}',
            ApiReply(200, body({"uf": "SP"}), 0.0),
            "record 0 lacks",
        ),
        ('{"min_records": 1}', ApiReply(200, b"<html>", 0.0), "reply is not JSON"),
    ],
)
def test_a_wrong_reply_fails_and_says_why(
    expect: str, reply: ApiReply, reason: str
) -> None:
    status, reasons = run(expect, reply)
    assert status == FAILED
    assert reason in reasons


def test_a_single_record_reply_is_checked_as_one_record() -> None:
    assert (
        run('{"schema": "awards"}', ApiReply(200, json.dumps(ROW).encode(), 0.0))[0]
        == PASSED
    )


def test_a_json_body_and_headers_are_sent_with_the_request() -> None:
    client = Canned(ApiReply(200, b"{}", 0.0))
    extra = {
        "request": "POST /mcp",
        "body": {"method": "tools/list"},
        "headers": {"Accept": "application/json"},
    }
    assert run_with('{"status": 200}', client, extra)[0] == PASSED
    assert client.sent == [
        (
            "POST",
            "/mcp",
            b'{"method": "tools/list"}',
            {"Accept": "application/json", "Content-Type": "application/json"},
        )
    ]


def test_a_request_without_a_body_sends_none() -> None:
    client = Canned(ApiReply(200, b"{}", 0.0))
    run_with('{"status": 200}', client)
    assert client.sent == [("GET", "/v1/datasets/awards", b"", {})]


def test_a_text_missing_from_the_reply_fails() -> None:
    reply = ApiReply(200, b'{"tools": [{"name": "search_catalog"}]}', 0.0)
    assert run('{"contains": ["search_catalog"]}', reply) == (PASSED, "")
    status, reasons = run('{"contains": ["search_catalog", "other"]}', reply)
    assert status == FAILED
    assert reasons == "reply lacks 'other'"


def test_headers_cannot_replace_the_key() -> None:
    with pytest.raises(ValueError, match="cannot set Authorization"):
        ApiRouteItem.model_validate(
            {
                "id": "api.t",
                "kind": "api_route",
                "request": "GET /v1/me",
                "headers": {"authorization": "Bearer x"},
            }
        )


def test_a_context_without_an_api_is_a_usage_error() -> None:
    with pytest.raises(click.UsageError):
        no_api()


def test_the_repo_feature_map_names_registry_datasets() -> None:
    names = load_registry().names()
    text = (Path(__file__).resolve().parents[3] / "features" / "api.yaml").read_text()
    for name in names:
        assert f"schema: {name}" in text


def test_a_schema_check_with_no_records_fails() -> None:
    status, reasons = run('{"schema": "awards"}', ApiReply(200, body(), 0.0))
    assert status == FAILED
    assert "no records to check" in reasons


def test_data_that_is_not_a_list_fails() -> None:
    reply = ApiReply(200, b'{"data": {"a": 1}}', 0.0)
    assert run('{"schema": "awards"}', reply) == (FAILED, "data is not a list")


class Counting:
    def __init__(self) -> None:
        self.opened = 0
        self.closed = 0

    def __call__(self) -> AbstractContextManager[ApiClient]:
        return self.session()

    @contextmanager
    def session(self) -> Generator[ApiClient]:
        self.opened += 1
        try:
            yield Canned(ApiReply(200, b"{}", 0.0))
        finally:
            self.closed += 1


def test_one_api_serves_every_item_and_is_closed_once() -> None:
    counting = Counting()
    shared = SharedApi(counting)
    for _ in range(3):
        with shared() as client:
            assert client.request("GET", "/v1/me").status == HTTP_OK
    assert (counting.opened, counting.closed) == (1, 0)
    shared.close()
    shared.close()
    assert (counting.opened, counting.closed) == (1, 1)
    SharedApi(counting).close()
    assert counting.opened == 1


class BrokenPool:
    async def execute(self, *args: object) -> None:
        raise OSError(POOL_REFUSED)


@pytest.mark.anyio
async def test_closing_the_local_api_always_closes_its_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed: list[bool] = []

    async def record(*args: object) -> None:
        closed.append(True)

    monkeypatch.setattr("foz_cli.verify.local_api.close_connections", record)
    app = FastAPI()
    app.state.services = SimpleNamespace(meter=None)
    api = LocalApi(
        app=app,
        connections=Connections(
            cast("asyncpg.Pool", BrokenPool()), cast("Redis", None)
        ),
        key="k",
        key_id=1,
        prefix="p",
        loop=asyncio.get_running_loop(),
    )
    with pytest.raises(OSError, match=POOL_REFUSED):
        await api.close()
    assert closed == [True]


class Probe:
    def __init__(self) -> None:
        self.entered_in: asyncio.Task[object] | None = None
        self.exited_in: asyncio.Task[object] | None = None
        self.exited = False

    @asynccontextmanager
    async def lifespan(self, app: FastAPI) -> AsyncGenerator[None]:
        self.entered_in = asyncio.current_task()
        try:
            yield
        finally:
            self.exited_in = asyncio.current_task()
            self.exited = True


@pytest.mark.anyio
async def test_the_lifespan_runs_in_one_task_until_the_api_closes() -> None:
    probe = Probe()
    app = FastAPI(lifespan=probe.lifespan)
    ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    stop = asyncio.Event()
    task = asyncio.create_task(hold_lifespan(app, ready, stop))
    await ready
    assert probe.entered_in is task
    assert not probe.exited
    stop.set()
    await task
    assert probe.exited_in is task


@pytest.mark.anyio
async def test_a_lifespan_that_fails_to_start_fails_theopen_local_api() -> None:
    @asynccontextmanager
    async def broken(app: FastAPI) -> AsyncGenerator[None]:
        raise OSError(START_FAILED)
        yield

    ready: asyncio.Future[None] = asyncio.get_running_loop().create_future()
    task = asyncio.create_task(
        hold_lifespan(FastAPI(lifespan=broken), ready, asyncio.Event())
    )
    with pytest.raises(OSError, match=START_FAILED):
        await ready
    await task


class Pool:
    def __init__(self) -> None:
        self.revoked: list[object] = []
        self.issued: list[int] = []

    async def execute(self, query: str, *args: object) -> None:
        self.revoked.append(args[0])

    @asynccontextmanager
    async def acquire(self) -> AsyncGenerator[None]:
        yield None


class Script:
    def __init__(self) -> None:
        self.cleared = False

    async def __call__(self, args: list[str]) -> None:
        self.cleared = True


class FakeRedis:
    def __init__(self) -> None:
        self.script = Script()

    def register_script(self, source: str) -> Script:
        return self.script


class Meter:
    async def flush(self) -> None:
        return None


class OpenWorld:
    def __init__(self, lifespan: Any) -> None:
        self.pool = Pool()
        self.redis = FakeRedis()
        self.lifespan = lifespan
        self.closed = 0
        self.key_issued = False

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        world = self
        services = SimpleNamespace(meter=Meter())

        async def open_connections(*args: object) -> Connections:
            return Connections(
                cast("asyncpg.Pool", world.pool), cast("Redis", world.redis)
            )

        async def close_connections(*args: object) -> None:
            world.closed += 1

        async def create_key(*args: object) -> SimpleNamespace:
            world.key_issued = True
            return SimpleNamespace(key="k", key_id=7)

        def create_app(*args: object, **kwargs: object) -> FastAPI:
            app = FastAPI(lifespan=world.lifespan)
            app.state.services = services
            return app

        def build_services(*args: object) -> SimpleNamespace:
            return services

        def nothing(*args: object) -> None:
            return None

        def model_copy(update: object) -> SimpleNamespace:
            return SimpleNamespace(problem_base="x")

        target = "foz_cli.verify.local_api."
        monkeypatch.setattr(target + "open_connections", open_connections)
        monkeypatch.setattr(target + "close_connections", close_connections)
        monkeypatch.setattr(target + "create_key", create_key)
        monkeypatch.setattr(target + "create_app", create_app)
        monkeypatch.setattr(target + "build_services", build_services)
        monkeypatch.setattr(target + "install_routes", nothing)
        monkeypatch.setattr(target + "DatasetAccess", nothing)
        settings = SimpleNamespace(load=lambda: SimpleNamespace(timezone="UTC"))
        monkeypatch.setattr(target + "Settings", settings)
        monkeypatch.setattr(
            target + "ApiSettings",
            SimpleNamespace(
                load=lambda: SimpleNamespace(
                    redis_prefix="p:",
                    problem_base="x",
                    model_copy=model_copy,
                )
            ),
        )


@pytest.mark.anyio
async def test_a_lifespan_that_fails_on_shutdown_still_revokes_the_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @asynccontextmanager
    async def failing_shutdown(app: FastAPI) -> AsyncGenerator[None]:
        yield
        raise OSError(STOP_FAILED)

    world = OpenWorld(failing_shutdown)
    world.install(monkeypatch)
    api = await local_api_module.open_local_api(asyncio.get_running_loop())
    with pytest.raises(OSError, match=STOP_FAILED):
        await api.close()
    assert world.pool.revoked == [7]
    assert world.redis.script.cleared
    assert world.closed == 1


@pytest.mark.anyio
async def test_a_lifespan_that_fails_on_startup_leaves_no_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    @asynccontextmanager
    async def broken(app: FastAPI) -> AsyncGenerator[None]:
        raise OSError(STARTUP_FAILED)
        yield

    world = OpenWorld(broken)
    world.install(monkeypatch)
    with pytest.raises(OSError, match=STARTUP_FAILED):
        await local_api_module.open_local_api(asyncio.get_running_loop())
    assert not world.key_issued
    assert world.closed == 1


@pytest.mark.anyio
async def test_a_cancelled_open_leaves_no_task_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    before = asyncio.all_tasks()
    started = asyncio.Event()
    left = asyncio.Event()

    @asynccontextmanager
    async def slow(app: FastAPI) -> AsyncGenerator[None]:
        started.set()
        try:
            await asyncio.sleep(60)
            yield
        finally:
            left.set()

    world = OpenWorld(slow)
    world.install(monkeypatch)
    opening = asyncio.create_task(
        local_api_module.open_local_api(asyncio.get_running_loop())
    )
    await started.wait()
    opening.cancel()
    with pytest.raises(asyncio.CancelledError):
        await opening
    assert left.is_set()
    assert not world.key_issued
    assert world.closed == 1
    assert not [t for t in asyncio.all_tasks() - before if not t.done()]
