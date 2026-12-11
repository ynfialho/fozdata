"""The ``api_route`` executor: status, time, record count and schema checks."""

import asyncio
import json
from collections.abc import Generator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import asyncpg
import click
import pytest
from fastapi import FastAPI
from lume_api.http.app import Connections
from lume_cli.main import build_cli
from lume_cli.verify.api_route import check
from lume_cli.verify.context import (
    FAILED,
    PASSED,
    ApiClient,
    ApiReply,
    Context,
    SharedApi,
    no_api,
)
from lume_cli.verify.local_api import LocalApi
from lume_cli.verify.schema import ApiRouteItem
from lume_datasets.registry import load_registry
from lume_ingest.manifest import Lake
from lume_ingest.registry import Registry
from psycopg import Connection
from redis.asyncio import Redis

HTTP_OK = 200
FIELDS = list(load_registry().get("awards").fields)
SYNC = {"updated_at": "x", "row_id": 1, "deleted_at": None}
ROW = {**dict.fromkeys(FIELDS), **SYNC}


class Canned:
    def __init__(self, reply: ApiReply) -> None:
        self.reply = reply

    def request(self, method: str, target: str) -> ApiReply:
        assert (method, target.startswith("/v1/")) == ("GET", True)
        return self.reply


def run(expect: str, reply: ApiReply) -> tuple[str, str]:
    item = ApiRouteItem.model_validate(
        {
            "id": "api.t",
            "kind": "api_route",
            "request": "GET /v1/datasets/awards",
            "expect": json.loads(expect),
        }
    )

    def api() -> AbstractContextManager[ApiClient]:
        return nullcontext(Canned(reply))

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
        raise OSError


@pytest.mark.anyio
async def test_closing_the_local_api_always_closes_its_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed: list[bool] = []

    async def record(*args: object) -> None:
        closed.append(True)

    monkeypatch.setattr("lume_cli.verify.local_api.close_connections", record)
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
    with pytest.raises(OSError):
        await api.close()
    assert closed == [True]
