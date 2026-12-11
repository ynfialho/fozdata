"""The ``api_route`` executor: status, time, record count and schema checks."""

import json
from collections.abc import Mapping
from contextlib import AbstractContextManager, nullcontext
from pathlib import Path
from typing import Any

import click
import pytest
from lume_cli.main import build_cli
from lume_cli.verify.api_route import check
from lume_cli.verify.context import (
    FAILED,
    PASSED,
    ApiClient,
    ApiReply,
    Context,
    no_api,
)
from lume_cli.verify.schema import ApiRouteItem
from lume_datasets.registry import load_registry
from lume_ingest.manifest import Lake
from lume_ingest.registry import Registry
from psycopg import Connection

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
