"""Which feed serves a sync request, what it says about it, and its failures.

The full feed over real history files, while publish, history and prune run, is
in ``packages/foz_cli/tests/test_history_feed.py``.
"""

import asyncio
import json
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from http import HTTPStatus
from typing import Any
from urllib.parse import quote

import pytest
from api_testing import Reply, call, delete_prefix, streamed, unique_prefix
from api_testing.gold import TODAY, WINDOW_START, Batch, Gold, make_gold, no_lake
from api_testing.stack import UPGRADE_URL, Stack
from foz_api.core.cold import ColdLimits, ColdPage, ColdReader
from foz_api.core.errors import ApiError, Problem
from foz_api.core.query import (
    NDJSON_TYPE,
    Condition,
    Cursor,
    SyncWindow,
    decode_cursor,
    encode_cursor,
)
from foz_api.core.routing import (
    MAX_FULL_LIMIT,
    MAX_HELD_PER_ACCOUNT,
    MAX_ROW_ID,
    HeldPages,
    window_bound,
)
from foz_api.http.routes import datasets
from foz_api.http.routes.datasets import ClosingStream
from foz_api.http.server import create_app_from_settings
from foz_common.settings import Settings
from foz_datasets.registry import DatasetSpec, load_registry
from redis.asyncio import from_url
from starlette.requests import ClientDisconnect

pytestmark = pytest.mark.anyio

NDJSON = [("accept", NDJSON_TYPE)]
RECENT = datetime(2026, 11, 1, tzinfo=UTC)
OLD = datetime(2024, 5, 1, tzinfo=UTC)
START = date(2025, 12, 1)
THROUGH = datetime(2026, 12, 20, 9, tzinfo=UTC)
JANUARY = datetime(2027, 1, 1, 12, tzinfo=UTC)
WINDOWED = {
    "procurements": "published_at",
    "awards": "awarded_at",
    "contracts": "ends_at",
    "sanctions": "ends_at",
}
REGISTRY = load_registry()
ROWS = 3
NOT_READY_SECONDS = "3600"


@dataclass
class FakeCold(ColdReader):
    """A cold reader that returns ``rows`` or raises ``error``, and records calls."""

    rows: list[dict[str, Any]] = field(default_factory=list[dict[str, Any]])
    error: ApiError | None = None
    gate: asyncio.Event | None = None
    windows: list[SyncWindow] = field(default_factory=list[SyncWindow])

    async def sync_page(
        self,
        spec: DatasetSpec,
        window: SyncWindow,
        conditions: Sequence[Condition] = (),
        *,
        include_deleted: bool = False,
    ) -> ColdPage:
        del spec, conditions
        assert include_deleted
        self.windows.append(window)
        if self.gate is not None:
            await self.gate.wait()
        if self.error is not None:
            raise self.error
        rows = self.rows[: window.limit]
        if not rows:
            return ColdPage([], window.cursor)
        return ColdPage(rows, Cursor(rows[-1]["updated_at"], rows[-1]["row_id"]))


def cold_rows(count: int) -> list[dict[str, Any]]:
    fields = dict.fromkeys(REGISTRY.get("awards").fields)
    return [
        {**fields, "row_id": n, "updated_at": OLD, "deleted_at": None}
        for n in range(1, count + 1)
    ]


async def drop_state(stack: Stack) -> None:
    await stack.pool.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_history_state")
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_publish_batches")


@pytest.fixture(name="stack")
async def stack_without_state(stack: Stack) -> AsyncIterator[Stack]:
    await drop_state(stack)
    yield stack
    await drop_state(stack)


async def record_watermark(
    stack: Stack, through: datetime | None, dataset: str = "awards"
) -> None:
    await stack.pool.execute(
        "CREATE TABLE IF NOT EXISTS gold._foz_history_state "
        "(dataset text PRIMARY KEY, complete_through timestamptz)"
    )
    await stack.pool.execute(
        "INSERT INTO gold._foz_history_state VALUES ($1, $2)", dataset, through
    )


async def record_batch(stack: Stack, dataset: str = "awards") -> None:
    await stack.pool.execute(
        "CREATE TABLE IF NOT EXISTS gold._foz_publish_batches "
        "(batch_id text PRIMARY KEY, dataset text NOT NULL)"
    )
    await stack.pool.execute(
        "INSERT INTO gold._foz_publish_batches VALUES ('b1', $1)", dataset
    )


async def ask(
    gold: Gold, key: str, query: str = "", dataset: str = "awards", **options: Any
) -> Reply:
    path = f"/v1/datasets/{dataset}?{query}"
    return await call(gold.stack.app, path, key=key, **options)


def slug(reply: Reply) -> str:
    return str(reply.json()["type"]).rsplit("/", 1)[-1]


def recent(dataset: str, *, partial: bool = True) -> dict[str, Any]:
    window = {"column": WINDOWED[dataset], "start": WINDOW_START}
    return {"scope": "recent", "partial": partial, "window": window, "through": None}


def full(through: datetime | None = None) -> dict[str, Any]:
    window = {"column": "awarded_at", "start": WINDOW_START}
    stamp = None if through is None else through.isoformat()
    return {"scope": "full", "partial": False, "window": window, "through": stamp}


def bounds(*pairs: tuple[str, Any]) -> list[Condition]:
    return [Condition("awarded_at", operator, value) for operator, value in pairs]


@pytest.mark.parametrize(
    ("conditions", "expected"),
    [
        ([], None),
        ([Condition("uf", "=", "SP")], None),
        (bounds((">=", date(2025, 12, 1))), "inside"),
        (bounds((">=", date(2025, 11, 30))), "before"),
        (bounds(("=", date(2025, 11, 30))), "before"),
        (bounds(("=", date(2026, 1, 1))), "inside"),
        (bounds(("<=", date(2025, 11, 30))), "before"),
        (bounds(("<=", date(2025, 12, 1))), None),
        (bounds((">=", date(2026, 1, 1)), ("<=", date(2020, 1, 1))), "inside"),
        (bounds((">=", date(2020, 1, 1)), ("<=", date(2026, 1, 1))), "before"),
        (bounds((">=", date(2020, 1, 1)), ("=", date(2026, 1, 1))), "inside"),
        (bounds((">=", datetime(2025, 12, 1, tzinfo=UTC))), "inside"),
        (bounds((">=", datetime(2025, 11, 30, 23, 59, tzinfo=UTC))), "before"),
        (bounds((">=", datetime(2025, 12, 1))), "inside"),
        (bounds((">=", datetime(2025, 11, 30, 23))), "before"),
    ],
)
def test_where_the_window_filters_begin(
    conditions: list[Condition], expected: str | None
) -> None:
    assert window_bound(REGISTRY.get("awards"), conditions, START) == expected


@pytest.mark.parametrize("plan", ["free", "pro"])
@pytest.mark.parametrize("dataset", sorted(WINDOWED))
async def test_a_request_without_a_window_filter_reads_the_recent_rows(
    stack: Stack, plan: str, dataset: str
) -> None:
    gold = await make_gold(stack)
    issued = await stack.key(plan)

    for query in ["", "limit=5"]:
        reply = await ask(gold, issued.key, query, dataset)
        assert reply.status == HTTPStatus.OK
        assert reply.json()["coverage"] == recent(dataset)


@pytest.mark.parametrize("plan", ["free", "pro"])
async def test_filters_that_do_not_reach_history_keep_working(
    stack: Stack, plan: str
) -> None:
    gold = await make_gold(stack)
    issued = await stack.key(plan)
    keys = await gold.insert_awards(ROWS, RECENT)
    await record_watermark(stack, THROUGH)

    for query, partial in [
        ("uf=SP", True),
        ("awarded_at__lte=2026-12-01", True),
        ("awarded_at__gte=2025-12-01", False),
        ("awarded_at__gte=2025-12-01&awarded_at__lte=2026-12-01", False),
    ]:
        reply = await ask(gold, issued.key, query)
        assert reply.status == HTTPStatus.OK, query
        body = reply.json()
        assert [row["procurement_id"] for row in body["data"]] == keys
        assert body["coverage"] == recent("awards", partial=partial), query


@pytest.mark.parametrize("dataset", ["contracts", "sanctions"])
async def test_a_filter_on_another_date_never_reaches_history(
    stack: Stack, dataset: str
) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("free")
    column = {"contracts": "signed_at", "sanctions": "starts_at"}[dataset]

    reply = await ask(gold, issued.key, f"{column}__gte=2015-01-01", dataset)

    assert reply.status == HTTPStatus.OK
    assert reply.json()["coverage"] == recent(dataset)


@pytest.mark.parametrize(
    "query",
    [
        "awarded_at__gte=2024-01-01",
        "awarded_at=2024-01-01",
        "awarded_at__lte=2024-01-01",
        "history=true",
        "history=true&awarded_at__gte=2026-01-01",
        f"cursor={encode_cursor(Cursor(OLD, 1, full=True))}",
        f"awarded_at__gte=2024-01-01&cursor={encode_cursor(Cursor(OLD, 1))}",
        f"history=true&cursor={encode_cursor(Cursor(OLD, 1))}",
    ],
)
async def test_a_plan_without_history_gets_a_403(stack: Stack, query: str) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("free")

    for headers in [[], NDJSON]:
        reply = await ask(gold, issued.key, query, headers=headers)

        assert reply.status == HTTPStatus.FORBIDDEN
        body = reply.json()
        assert slug(reply) == "history-required"
        assert "from 2025-12-01 on (awarded_at)" in body["detail"]
        assert {
            name: body[name]
            for name in ("dataset", "window_column", "window_start", "upgrade_url")
        } == {
            "dataset": "awards",
            "window_column": "awarded_at",
            "window_start": WINDOW_START,
            "upgrade_url": UPGRADE_URL,
        }
    assert await stack.meter.month_records(issued.account_id) == 0


async def test_a_dataset_pruned_with_its_parent_has_the_same_two_feeds(
    stack: Stack,
) -> None:
    gold = await make_gold(stack)
    free, pro = await stack.key("free"), await stack.key("pro")
    items = "procurement_items"

    by_id = await ask(gold, free.key, "procurement_id=x", items)
    assert by_id.json()["coverage"] == {
        "scope": "recent",
        "partial": True,
        "window": None,
        "through": None,
    }
    refused = await ask(gold, free.key, "history=true", items)
    assert refused.status == HTTPStatus.FORBIDDEN
    assert refused.json()["window_start"] is None
    assert "recent rows of procurement_items" in refused.json()["detail"]
    whole = await ask(gold, pro.key, "history=true", items)
    assert whole.json()["coverage"]["scope"] == "full"
    await record_watermark(stack, THROUGH, "procurements")
    await record_batch(stack, items)
    assert (await ask(gold, pro.key, "history=true", items)).status == (
        HTTPStatus.SERVICE_UNAVAILABLE
    )


@pytest.mark.parametrize("plan", ["free", "pro"])
async def test_a_dataset_that_is_never_pruned_is_always_whole(
    stack: Stack, plan: str
) -> None:
    gold = await make_gold(stack)
    issued = await stack.key(plan)
    await record_batch(stack, "company")

    for query in ["", "history=true"]:
        reply = await ask(gold, issued.key, query, "company")
        assert reply.status == HTTPStatus.OK
        assert reply.json()["coverage"] == {
            "scope": "full",
            "partial": False,
            "window": None,
            "through": None,
        }


@pytest.mark.parametrize("state", ["no table", "no row", "null"])
async def test_postgres_serves_the_full_feed_until_the_first_publish(
    stack: Stack, state: str
) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("pro")
    old = await gold.insert_awards(ROWS, OLD)
    new = await gold.insert_awards(ROWS, RECENT, Batch(start=100))
    if state != "no table":
        await record_watermark(stack, None, "awards" if state == "null" else "other")
        await record_batch(stack, "contracts")

    seen: list[str] = []
    query = "history=true&limit=2"
    while True:
        body = (await ask(gold, issued.key, query)).json()
        assert body["coverage"] == full()
        seen += [row["procurement_id"] for row in body["data"]]
        if not body["has_more"]:
            break
        assert decode_cursor(body["next_cursor"]).full
        query = f"limit=2&cursor={body['next_cursor']}"
    assert seen == old + new
    streamed_page = await ask(gold, issued.key, "history=true", headers=NDJSON)
    meta = json.loads(streamed_page.body.splitlines()[-1])["_meta"]
    assert meta["coverage"] == full()
    assert decode_cursor(meta["next_cursor"]).full

    await record_batch_again(stack)
    for headers in [[], NDJSON]:
        reply = await ask(gold, issued.key, "history=true", headers=headers)
        assert reply.status == HTTPStatus.SERVICE_UNAVAILABLE
        assert slug(reply) == "history-not-ready"
        assert reply.headers["retry-after"] == NOT_READY_SECONDS


async def record_batch_again(stack: Stack) -> None:
    await stack.pool.execute("DROP TABLE IF EXISTS gold._foz_publish_batches")
    await record_batch(stack)


async def test_recent_requests_read_neither_the_lake_nor_the_watermark(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("pro")
    keys = await gold.insert_awards(ROWS, RECENT)

    async def forbidden(*_: object, **__: object) -> None:
        msg = "a recent request must not get here"
        raise AssertionError(msg)

    monkeypatch.setattr(gold.feeds, "_watermark", forbidden)
    monkeypatch.setattr(gold.feeds.cold, "sync_page", forbidden)
    for query in ["", "uf=SP", "awarded_at__gte=2026-01-01"]:
        reply = await ask(gold, issued.key, query)
        assert [row["procurement_id"] for row in reply.json()["data"]] == keys
        lines = (await ask(gold, issued.key, query, headers=NDJSON)).body.splitlines()
        assert len(lines) == ROWS + 1
        assert json.loads(lines[-1])["_meta"]["coverage"]["scope"] == "recent"


async def test_without_a_lake_only_the_full_feed_fails(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("pro")
    await gold.insert_awards(ROWS, RECENT)
    await record_watermark(stack, THROUGH)

    assert (await ask(gold, issued.key)).status == HTTPStatus.OK
    reply = await ask(gold, issued.key, "history=true")

    assert reply.status == HTTPStatus.SERVICE_UNAVAILABLE
    assert slug(reply) == "history-unavailable"
    assert reply.headers["retry-after"]


@pytest.mark.parametrize(
    "query", ["history=true", "awarded_at__gte=2024-01-01", "awarded_at=2024-01-01"]
)
async def test_a_history_request_reads_the_cold_store_up_to_the_watermark(
    stack: Stack, query: str
) -> None:
    cold = FakeCold(no_lake(), rows=cold_rows(5))
    gold = await make_gold(stack, cold=cold)
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)

    body = (await ask(gold, issued.key, f"{query}&limit=2")).json()

    assert len(body["data"]) == len([1, 2])
    assert (body["has_more"], body["coverage"]) == (True, full(THROUGH))
    assert decode_cursor(body["next_cursor"]) == Cursor(OLD, 2, full=True)
    (window,) = cold.windows
    assert window.through == THROUGH
    resumed = await ask(gold, issued.key, f"limit=5&cursor={body['next_cursor']}")
    assert resumed.json()["coverage"] == full(THROUGH)
    assert cold.windows[-1].cursor == Cursor(OLD, 2, full=True)


async def test_the_end_of_the_full_feed_is_answered_without_the_lake(
    stack: Stack,
) -> None:
    cold = FakeCold(no_lake(), rows=cold_rows(ROWS))
    gold = await make_gold(stack, cold=cold)
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)

    first = (await ask(gold, issued.key, "history=true")).json()
    assert first["has_more"] is False
    assert decode_cursor(first["next_cursor"]) == Cursor(THROUGH, MAX_ROW_ID, full=True)
    again = (await ask(gold, issued.key, f"cursor={first['next_cursor']}")).json()
    assert (again["data"], again["next_cursor"]) == ([], first["next_cursor"])
    after = quote((THROUGH + timedelta(seconds=1)).isoformat())
    late = (await ask(gold, issued.key, f"history=true&updated_since={after}")).json()
    assert (late["data"], late["next_cursor"]) == ([], None)
    assert len(cold.windows) == 1

    await stack.pool.execute(
        "UPDATE gold._foz_history_state SET complete_through = $1", TODAY
    )
    await ask(gold, issued.key, f"cursor={first['next_cursor']}")
    assert len(cold.windows) == len(["first", "after the watermark moved"])


async def test_the_full_feed_streams_ndjson_in_batches(stack: Stack) -> None:
    count = 2500
    cold = FakeCold(no_lake(), rows=cold_rows(count))
    gold = await make_gold(stack, cold=cold)
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)

    query = f"history=true&limit={MAX_FULL_LIMIT}"
    reply = await ask(gold, issued.key, query, headers=NDJSON)

    lines = reply.body.splitlines()
    meta = json.loads(lines[-1])["_meta"]
    assert len(lines) == count + 1
    assert reply.chunks > len([1, 2, 3])
    assert (meta["records"], meta["has_more"]) == (count, False)
    assert meta["coverage"] == full(THROUGH)
    assert decode_cursor(meta["next_cursor"]).updated_at == THROUGH
    assert await stack.meter.month_records(issued.account_id) == count
    over = f"history=true&limit={MAX_FULL_LIMIT + 1}"
    refused = await ask(gold, issued.key, over, headers=NDJSON)
    assert refused.status == HTTPStatus.UNPROCESSABLE_ENTITY
    assert refused.json()["maximum"] == MAX_FULL_LIMIT


async def test_a_cursor_belongs_to_the_feed_that_issued_it(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("pro")
    await gold.insert_awards(ROWS, RECENT)
    first = (await ask(gold, issued.key, "limit=1")).json()
    token = first["next_cursor"]
    assert decode_cursor(token).full is False

    mixed = await ask(gold, issued.key, f"history=true&cursor={token}")

    assert (mixed.status, slug(mixed)) == (HTTPStatus.BAD_REQUEST, "invalid-cursor")
    assert "without a cursor" in mixed.json()["detail"]
    kept = await ask(gold, issued.key, f"cursor={token}&awarded_at__gte=2024-01-01")
    assert kept.status == HTTPStatus.OK
    assert kept.json()["coverage"] == recent("awards")


async def test_a_sync_survives_the_turn_of_the_month(stack: Stack) -> None:
    gold = await make_gold(stack)
    free, pro = await stack.key("free"), await stack.key("pro")
    keys = await gold.insert_awards(ROWS, RECENT)
    query = "limit=1&awarded_at__gte=2025-12-01"
    tokens = {
        issued.key: (await ask(gold, issued.key, query)).json()["next_cursor"]
        for issued in (free, pro)
    }

    gold.feeds.clock = lambda: JANUARY

    paid = await ask(gold, pro.key, f"{query}&cursor={tokens[pro.key]}")
    assert paid.json()["data"][0]["procurement_id"] == keys[1]
    assert paid.json()["coverage"] == {
        **recent("awards"),
        "window": {"column": "awarded_at", "start": "2026-01-01"},
    }
    refused = await ask(gold, free.key, f"{query}&cursor={tokens[free.key]}")
    assert refused.status == HTTPStatus.FORBIDDEN
    assert refused.json()["window_start"] == "2026-01-01"
    assert "Your cursor is still valid" in refused.json()["detail"]
    moved = "limit=1&awarded_at__gte=2026-01-01"
    resumed = await ask(gold, free.key, f"{moved}&cursor={tokens[free.key]}")
    assert resumed.json()["data"][0]["procurement_id"] == keys[1]


async def test_the_window_starts_in_the_configured_timezone(stack: Stack) -> None:
    gold = await make_gold(stack)
    issued = await stack.key("free")

    for hour, start in [(2, "2025-12-01"), (4, "2026-01-01")]:
        at = datetime(2027, 1, 1, hour, tzinfo=UTC)
        gold.feeds.clock = lambda at=at: at
        reply = await ask(gold, issued.key)
        assert reply.json()["coverage"]["window"]["start"] == start


@pytest.mark.parametrize("headers", [[], NDJSON])
@pytest.mark.parametrize(
    ("status", "name"),
    [
        (HTTPStatus.SERVICE_UNAVAILABLE, "history-busy"),
        (HTTPStatus.GATEWAY_TIMEOUT, "history-timeout"),
    ],
)
async def test_a_failed_history_query_is_an_error_and_charges_nothing(
    stack: Stack, headers: list[tuple[str, str]], status: HTTPStatus, name: str
) -> None:
    error = ApiError(Problem(status, name, "no", headers=(("Retry-After", "5"),)))
    gold = await make_gold(stack, cold=FakeCold(no_lake(), error=error))
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)

    reply = await ask(gold, issued.key, "history=true", headers=headers)

    assert (reply.status, slug(reply)) == (status, name)
    assert reply.headers["retry-after"] == "5"
    assert reply.headers["ratelimit-limit"]
    assert await stack.meter.month_records(issued.account_id) == 0
    assert (await ask(gold, issued.key, "history=true")).status == status


async def test_an_account_runs_one_history_query_at_a_time(stack: Stack) -> None:
    cold = FakeCold(no_lake(), ColdLimits(retry_after_seconds=7), gate=asyncio.Event())
    gold = await make_gold(stack, cold=cold)
    first, other = await stack.key("pro"), await stack.key("pro")
    await record_watermark(stack, THROUGH)
    assert cold.gate is not None

    running = asyncio.create_task(ask(gold, first.key, "history=true"))
    while not cold.windows:
        await asyncio.sleep(0.01)
    second = await ask(gold, first.key, "history=true")
    apart = asyncio.create_task(ask(gold, other.key, "history=true"))
    while len(cold.windows) == 1:
        await asyncio.sleep(0.01)
    cold.gate.set()

    assert (second.status, slug(second)) == (
        HTTPStatus.SERVICE_UNAVAILABLE,
        "history-busy",
    )
    assert second.headers["retry-after"] == "7"
    assert (await running).status == (await apart).status == HTTPStatus.OK
    assert (await ask(gold, first.key, "history=true")).status == HTTPStatus.OK


async def test_slow_history_clients_are_capped_apart_from_recent_streams(
    stack: Stack,
) -> None:
    cold = FakeCold(no_lake(), rows=cold_rows(ROWS))
    gold = await make_gold(stack, cold=cold, streams=1)
    gold.feeds.held = HeldPages(1)
    slow, other = await stack.key("pro"), await stack.key("pro")
    await gold.insert_awards(ROWS, RECENT)
    await record_watermark(stack, THROUGH)
    started, release = asyncio.Event(), asyncio.Event()

    async def hold() -> None:
        started.set()
        await release.wait()

    path = "/v1/datasets/awards?history=true"
    first = asyncio.create_task(streamed(stack.app, path, slow.key, NDJSON, hold))
    await started.wait()
    busy = await ask(gold, other.key, "history=true", headers=NDJSON)

    assert (busy.status, slug(busy)) == (
        HTTPStatus.SERVICE_UNAVAILABLE,
        "streams-busy",
    )
    assert busy.headers["retry-after"] == "1"
    assert await stack.meter.month_records(other.account_id) == 0
    assert len(cold.windows) == 1
    assert (await ask(gold, other.key, headers=NDJSON)).status == HTTPStatus.OK
    assert (await ask(gold, other.key, "history=true")).status == HTTPStatus.OK
    release.set()
    assert (await first).status == HTTPStatus.OK
    again = await ask(gold, other.key, "history=true", headers=NDJSON)
    assert again.status == HTTPStatus.OK


async def test_a_held_page_is_released_when_the_read_or_the_client_fails(
    stack: Stack,
) -> None:
    cold = FakeCold(no_lake(), rows=cold_rows(ROWS))
    gold = await make_gold(stack, cold=cold)
    gold.feeds.held = HeldPages(1)
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)

    async def drop() -> None:
        raise ConnectionResetError

    path = "/v1/datasets/awards?history=true"
    await streamed(stack.app, path, issued.key, NDJSON, drop)
    status = HTTPStatus.GATEWAY_TIMEOUT
    cold.error = ApiError(Problem(status, "history-timeout", "no"))
    failed = await ask(gold, issued.key, "history=true", headers=NDJSON)
    assert failed.status == status
    cold.error = None

    served = await ask(gold, issued.key, "history=true", headers=NDJSON)
    assert served.status == HTTPStatus.OK


async def test_a_held_page_is_released_when_the_body_never_starts() -> None:
    held = HeldPages(1)

    async def body() -> AsyncIterator[bytes]:
        yield b""

    async def receive() -> dict[str, Any]:
        await asyncio.Event().wait()
        return {}

    async def send(_: object) -> None:
        raise ConnectionResetError

    response = ClosingStream(body(), held.take(1, 1))
    with pytest.raises(ApiError, match="Too many history pages"):
        held.take(2, 1)
    scope = {"type": "http", "asgi": {"spec_version": "2.4"}}
    with pytest.raises(ClientDisconnect):
        await response(scope, receive, send)
    held.take(1, 1).release()


async def test_an_account_holds_two_history_pages_and_leaves_room_for_others(
    stack: Stack,
) -> None:
    cold = FakeCold(no_lake(), rows=cold_rows(ROWS))
    gold = await make_gold(stack, cold=cold)
    slow, other = await stack.key("pro"), await stack.key("pro")
    await record_watermark(stack, THROUGH)
    release = asyncio.Event()
    started: list[asyncio.Event] = []
    running: list[asyncio.Task[Reply]] = []
    path = "/v1/datasets/awards?history=true"
    for _ in range(MAX_HELD_PER_ACCOUNT):
        begun = asyncio.Event()

        async def hold(begun: asyncio.Event = begun) -> None:
            begun.set()
            await release.wait()

        running.append(
            asyncio.create_task(streamed(stack.app, path, slow.key, NDJSON, hold))
        )
        started.append(begun)
        await begun.wait()

    third = await ask(gold, slow.key, "history=true", headers=NDJSON)
    assert (third.status, slug(third)) == (
        HTTPStatus.SERVICE_UNAVAILABLE,
        "streams-busy",
    )
    assert "This account is already downloading 2" in third.json()["detail"]
    assert third.headers["retry-after"] == "1"
    assert len(cold.windows) == MAX_HELD_PER_ACCOUNT
    served = await ask(gold, other.key, "history=true", headers=NDJSON)
    assert served.status == HTTPStatus.OK
    release.set()
    for reply in await asyncio.gather(*running):
        assert reply.status == HTTPStatus.OK
    assert await stack.meter.month_records(slow.account_id) == ROWS * len(running)
    again = await ask(gold, slow.key, "history=true", headers=NDJSON)
    assert again.status == HTTPStatus.OK


async def test_a_client_that_stops_reading_is_cut_and_frees_its_place(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(datasets, "HELD_CHUNK_BYTES", 1)
    gold = await make_gold(stack, cold=FakeCold(no_lake(), rows=cold_rows(5)))
    gold.feeds.held = HeldPages(1, idle_seconds=0.05)
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)
    bodies = 0

    async def stall_on_the_third() -> None:
        nonlocal bodies
        bodies += 1
        if bodies == len([1, 2, 3]):
            await asyncio.Event().wait()

    path = "/v1/datasets/awards?history=true"
    reply = await asyncio.wait_for(
        streamed(stack.app, path, issued.key, NDJSON, stall_on_the_third), 10
    )

    lines = [json.loads(line) for line in reply.body.splitlines()]
    assert [line["row_id"] for line in lines] == [1, 2]
    assert reply.chunks == len(lines)
    assert await stack.meter.month_records(issued.account_id) == len([1, 2, 3])
    again = await ask(gold, issued.key, "history=true", headers=NDJSON)
    assert "_meta" in json.loads(again.body.splitlines()[-1])


async def test_a_slow_client_that_keeps_reading_is_not_cut(
    stack: Stack, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(datasets, "HELD_CHUNK_BYTES", 1)
    count = 15
    gold = await make_gold(stack, cold=FakeCold(no_lake(), rows=cold_rows(count)))
    idle = 0.5
    gold.feeds.held = HeldPages(1, idle_seconds=idle)
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)

    async def slowly() -> None:
        await asyncio.sleep(idle / 10)

    path = "/v1/datasets/awards?history=true"
    began = asyncio.get_running_loop().time()
    reply = await streamed(stack.app, path, issued.key, NDJSON, slowly)

    assert asyncio.get_running_loop().time() - began > idle
    assert json.loads(reply.body.splitlines()[-1])["_meta"]["records"] == count


async def test_a_page_that_reads_no_history_needs_no_place(stack: Stack) -> None:
    cold = FakeCold(no_lake(), rows=cold_rows(ROWS))
    gold = await make_gold(stack, cold=cold)
    gold.feeds.held = HeldPages(0)
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)
    end = encode_cursor(Cursor(THROUGH, MAX_ROW_ID, full=True))
    after = quote((THROUGH + timedelta(seconds=1)).isoformat())

    for query, position in [
        (f"cursor={end}", end),
        (f"history=true&updated_since={after}", None),
    ]:
        reply = await ask(gold, issued.key, query, headers=NDJSON)
        assert reply.status == HTTPStatus.OK
        (line,) = reply.body.splitlines()
        meta = json.loads(line)["_meta"]
        assert (meta["records"], meta["next_cursor"]) == (0, position)
    assert cold.windows == []
    for query in [
        "history=true",
        f"history=true&updated_since={quote(THROUGH.isoformat())}",
        f"cursor={encode_cursor(Cursor(THROUGH, 1, full=True))}",
    ]:
        reply = await ask(gold, issued.key, query, headers=NDJSON)
        assert slug(reply) == "streams-busy"


async def test_a_dropped_client_is_charged_for_the_history_it_received(
    stack: Stack,
) -> None:
    await make_gold(stack, cold=FakeCold(no_lake(), rows=cold_rows(2500)))
    issued = await stack.key("pro")
    await record_watermark(stack, THROUGH)
    bodies = 0

    async def drop_after_one() -> None:
        nonlocal bodies
        bodies += 1
        if bodies > 1:
            msg = "client went away"
            raise OSError(msg)

    path = f"/v1/datasets/awards?history=true&limit={MAX_FULL_LIMIT}"
    await streamed(stack.app, path, issued.key, NDJSON, drop_after_one)

    charged = await stack.meter.month_records(issued.account_id)
    assert 0 < charged < len(cold_rows(2500))


async def test_the_running_api_serves_recent_rows_without_a_lake_and_closes(
    stack: Stack,
    billing_db: str,
    redis_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gold = await make_gold(stack)
    keys = await gold.insert_awards(ROWS, RECENT)
    await record_watermark(stack, THROUGH)
    issued = await stack.key("pro")
    prefix = unique_prefix()
    monkeypatch.setenv("FOZ_DATABASE_URL", billing_db)
    monkeypatch.setenv("FOZ_VALKEY_URL", redis_url)
    monkeypatch.setenv("FOZ_API_REDIS_PREFIX", prefix)
    monkeypatch.delenv("FOZ_LAKE_ACCESS_KEY", raising=False)
    monkeypatch.delenv("FOZ_LAKE_SECRET_KEY", raising=False)
    load = Settings.load
    monkeypatch.setattr(Settings, "load", lambda: load(env_file=None))
    closed: list[ColdReader] = []
    close = ColdReader.close

    async def recording(reader: ColdReader) -> None:
        await close(reader)
        closed.append(reader)

    monkeypatch.setattr(ColdReader, "close", recording)
    app = create_app_from_settings()
    try:
        async with app.router.lifespan_context(app):
            hot = await call(app, "/v1/datasets/awards", key=issued.key)
            assert [r["procurement_id"] for r in hot.json()["data"]] == keys
            cold = await call(app, "/v1/datasets/awards?history=true", key=issued.key)
            assert (cold.status, slug(cold)) == (
                HTTPStatus.SERVICE_UNAVAILABLE,
                "history-unavailable",
            )
            assert closed == []
            assert app.state.feeds.upgrade_url == "/pricing"
        assert closed == [app.state.feeds.cold]
    finally:
        client = from_url(redis_url)
        await delete_prefix(client, prefix)
        await client.aclose()
