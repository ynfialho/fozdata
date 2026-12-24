"""The cold reader on MinIO, checked against the hot queries on Postgres."""

import asyncio
import logging
import socket
import threading
import time
import uuid
from collections.abc import AsyncGenerator, Iterator, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from http import HTTPStatus
from pathlib import Path
from string import Template
from typing import Any

import asyncpg
import duckdb
import pytest
from botocore.exceptions import EndpointConnectionError
from fake_source.lake import connect_minio, minio_settings
from foz_api.core import cold
from foz_api.core.cold import ColdLimits, ColdReader, reachable_keys
from foz_api.core.errors import ApiError
from foz_api.core.query import (
    Condition,
    Cursor,
    Match,
    Ordering,
    SyncWindow,
    decode_cursor,
    encode_cursor,
    encode_json,
    lookup_query,
    position_of,
    record_dict,
    sync_query,
)
from foz_common.settings import Settings
from foz_datasets.registry import DatasetSpec
from foz_lake import LakeClient
from foz_lake.duckdb import connect
from foz_lake.history import history_latest

pytestmark = pytest.mark.anyio

JANUARY = datetime(2026, 1, 10, 3, 0, 0, 123456, tzinfo=UTC)
FEBRUARY = datetime(2026, 2, 10, 3, tzinfo=UTC)
MARCH = datetime(2026, 3, 10, 3, tzinfo=UTC)
BRASILIA = timezone(timedelta(hours=-3))
SUPPLIER = "11222333000181"
OTHER = "45997418000153"
SCALE = Decimal("1.0000000000")
ALL = 100
SHORT = 0.5
PROMPT = 5.0
COLUMNS = {
    "item_id": ("varchar", "text"),
    "part_no": ("integer", "integer"),
    "supplier_cnpj": ("varchar", "text"),
    "label": ("varchar", "text"),
    "amount": ("decimal(38,10)", "numeric"),
    "event_date": ("date", "date"),
    "seen_at": ("timestamptz", "timestamptz"),
    "is_open": ("boolean", "boolean"),
    "source_name": ("varchar", "text"),
    "source_record_id": ("varchar", "text"),
    "run_id": ("varchar", "text"),
    "row_hash": ("varchar", "text"),
    "row_id": ("bigint", "bigint"),
    "updated_at": ("timestamptz", "timestamptz"),
    "deleted_at": ("timestamptz", "timestamptz"),
}
HIDDEN = ("row_hash", "row_id", "updated_at", "deleted_at")
FIELDS = tuple(name for name in COLUMNS if name not in HIDDEN)
MARKS = ", ".join(f"${number}" for number in range(1, len(COLUMNS) + 1))
# asyncpg drops the scale of a zero; publish writes numerics as text, which keeps it.
HOT_MARKS = MARKS.replace("$5", "$5::text::numeric")
DELETE = Template("DELETE FROM $table WHERE item_id = $$1 AND part_no = $$2")
INSERT = Template("INSERT INTO $table VALUES ($marks)")
# Long enough (over 10 s) to time out, short enough that a broken interrupt fails
# the test instead of hanging it.
SLOW = Template(
    "select $names, timestamptz '2020-01-01' + to_seconds(a.range + b.range) "
    "as updated_at from range(10000000) a, range(20) b"
)
Row = dict[str, Any]


def row(number: int, stamp: datetime, **changes: Any) -> Row:
    values: Row = {
        "item_id": f"i{number:03d}",
        "part_no": 1,
        "supplier_cnpj": SUPPLIER,
        "label": f"label {number}",
        "amount": Decimal(number) * SCALE,
        "event_date": date(2024, 1, 1) + timedelta(days=number),
        "seen_at": datetime(2024, 1, 1, 12, 30, 0, number, tzinfo=UTC),
        "is_open": number % 2 == 0,
        "source_name": "fake",
        "source_record_id": f"i{number:03d}",
        "run_id": "r1",
        "row_hash": "h",
        "row_id": number,
        "updated_at": stamp,
        "deleted_at": None,
    }
    return values | changes


@dataclass
class Scene:
    pool: asyncpg.Pool
    lake: LakeClient
    settings: Settings
    tmp: Path
    spec: DatasetSpec
    root: str
    readers: list[ColdReader] = field(default_factory=list[ColdReader])
    batches: int = 0

    def reader(self, limits: ColdLimits | None = None) -> ColdReader:
        reader = ColdReader(self.settings, limits or ColdLimits(), self.root)
        self.readers.append(reader)
        return reader

    async def batch(self, month: str, rows: Sequence[Row], number: int = 0) -> str:
        """Write one history file and upsert its rows into Postgres."""
        self.batches += 1
        batch_id = f"{number or self.batches:026d}"
        path = self.tmp / f"{batch_id}.parquet"
        kinds = ", ".join(f'"{name}" {kinds[0]}' for name, kinds in COLUMNS.items())
        values = [tuple(entry[name] for name in COLUMNS) for entry in rows]
        with duckdb.connect() as con:
            con.execute(f"create table batch ({kinds})")
            con.executemany(INSERT.substitute(table="batch", marks=MARKS), values)
            con.execute(f"copy batch to '{path}' (format parquet)")
        name = f"{self.spec.name}/batch_month={month}/{batch_id}.parquet"
        key = f"history/{name}"
        self.lake.put_bytes(f"{self.root}{key}", path.read_bytes())
        await self.pool.executemany(
            DELETE.substitute(table=self.spec.table),
            [(entry["item_id"], entry["part_no"]) for entry in rows],
        )
        at = list(COLUMNS).index("amount")
        await self.pool.executemany(
            INSERT.substitute(table=self.spec.table, marks=HOT_MARKS),
            [
                (*v[:at], None if v[at] is None else f"{v[at]:f}", *v[at + 1 :])
                for v in values
            ],
        )
        return key

    async def hot_sync(
        self, window: SyncWindow, conditions: Sequence[Condition] = ()
    ) -> tuple[list[Row], Cursor | None]:
        query = sync_query(self.spec, window, conditions)
        found = await self.pool.fetch(query.sql, *query.args)
        last = position_of(found[-1]) if found else window.cursor
        return [record_dict(self.spec, r, sync=True) for r in found], last


def make_spec(name: str) -> DatasetSpec:
    return DatasetSpec(
        name=name,
        table=f"gold.{name}",
        primary_key=("item_id", "part_no"),
        filters=("supplier_cnpj", "label", "event_date"),
        fields=FIELDS,
        min_plan="free",
        sources=("fake",),
        license="test",
        attribution="test",
        redistributable=False,
    )


@pytest.fixture(scope="module")
def settings() -> Settings:
    with pytest.MonkeyPatch.context() as patch:
        return minio_settings(patch)


@pytest.fixture
async def scene(
    billing_db: str, settings: Settings, tmp_path: Path
) -> AsyncGenerator[Scene]:
    lake = connect_minio(settings)
    spec = make_spec(f"c{uuid.uuid4().hex[:12]}")
    pool = await asyncpg.create_pool(billing_db, min_size=1, max_size=2)
    kinds = ", ".join(f'"{name}" {kinds[1]}' for name, kinds in COLUMNS.items())
    await pool.execute("CREATE SCHEMA IF NOT EXISTS gold")
    await pool.execute(f"CREATE TABLE {spec.table} ({kinds})")
    root = f"tests/cold/{uuid.uuid4().hex}/"
    made = Scene(pool, lake, settings, tmp_path, spec, root)
    try:
        yield made
    finally:
        for reader in made.readers:
            await reader.close()
        await pool.execute(f"DROP TABLE {spec.table}")
        await pool.close()


async def fill(scene: Scene) -> None:
    """Three batches: 12 rows, then changes, nulls, a deletion and a return."""
    await fill_two_months(scene)
    await fill_march(scene)


async def fill_two_months(scene: Scene) -> None:
    first = [row(n, JANUARY) for n in range(1, 13)]
    await scene.batch("2026-01", first)
    await scene.batch(
        "2026-02",
        [
            row(2, FEBRUARY, event_date=date(2030, 1, 1), label="moved"),
            row(3, FEBRUARY, deleted_at=FEBRUARY),
            row(4, FEBRUARY, deleted_at=FEBRUARY),
            row(5, FEBRUARY, event_date=None, label=None, amount=None, seen_at=None),
            row(6, FEBRUARY, amount=Decimal(0) * SCALE, label="Ação"),
            row(7, FEBRUARY, supplier_cnpj=OTHER, label="LABEL 7"),
            row(8, FEBRUARY, supplier_cnpj=None, label=""),
        ],
    )


async def fill_march(scene: Scene) -> None:
    await scene.batch(
        "2026-03",
        [
            row(4, MARCH, label="back"),
            row(9, MARCH, event_date=None, amount=Decimal("-1.5000000000")),
            row(13, MARCH, item_id="i001", part_no=2, label='it\'s "quoted"'),
        ],
    )


def window(
    limit: int = ALL,
    cursor: Cursor | None = None,
    since: datetime | None = None,
    lag: float = 0.0,
) -> SyncWindow:
    return SyncWindow(limit, lag, cursor, since)


FILTERS = [
    [],
    [Condition("supplier_cnpj", "=", SUPPLIER)],
    [Condition("event_date", ">=", date(2024, 1, 5))],
    [Condition("event_date", "<=", date(2024, 1, 5))],
    [
        Condition("event_date", ">=", date(2024, 1, 3)),
        Condition("event_date", "<=", date(2024, 1, 9)),
    ],
    [Condition("label", "=", "label 1")],
    [Condition("label", "=", "LABEL 1")],
    [Condition("label", "=", "")],
    [Condition("label", ">=", "label 7")],
    [Condition("label", "<=", "label 7")],
    [Condition("label", ">=", "LABEL 7")],
    [Condition("label", "<=", "B")],
    [Condition("label", "=", 'it\'s "quoted"')],
    [Condition("label", "=", "x' OR '1'='1")],
    [Condition("item_id", "=", "i002")],
    [Condition("item_id", ">=", "I005")],
    [Condition("part_no", "=", 2)],
    [Condition("amount", ">=", Decimal("8.5"))],
    [Condition("amount", ">=", Decimal("8.00000000001"))],
    [Condition("amount", "<=", Decimal("7.99999999999"))],
    [Condition("amount", "=", Decimal("8.00000000001"))],
    [Condition("amount", "=", Decimal("8.00000000000"))],
    [Condition("amount", ">=", Decimal("-1.50000000001"))],
    [Condition("amount", ">=", Decimal("8." + "0" * 40 + "1"))],
    [Condition("amount", "<=", Decimal("1234567890123456789012345678.99999999999"))],
    [Condition("amount", ">=", Decimal("1e-9999"))],
    [Condition("amount", "=", Decimal("12." + "0" * 50))],
    [Condition("is_open", "=", True)],
    [Condition("seen_at", ">=", datetime(2024, 1, 1, 9, 30, 0, 9, tzinfo=BRASILIA))],
]


@pytest.mark.parametrize("conditions", FILTERS)
async def test_a_page_through_a_moment_equals_the_hot_page_of_that_moment(
    scene: Scene, conditions: list[Condition]
) -> None:
    await fill_two_months(scene)
    starts = [
        window(),
        window(cursor=Cursor(JANUARY, 9)),
        window(since=FEBRUARY),
        window(cursor=Cursor(FEBRUARY, 3)),
    ]
    then = [await scene.hot_sync(start, conditions) for start in starts]
    await fill_march(scene)
    reader = scene.reader()

    for start, (rows, position) in zip(starts, then, strict=True):
        ends = replace(start, lag_seconds=10.0**9, through=FEBRUARY)
        page = await reader.sync_page(
            scene.spec, ends, conditions, include_deleted=True
        )
        assert page.rows == rows
        assert page.position == position


@pytest.mark.parametrize("conditions", FILTERS)
async def test_a_sync_page_equals_the_hot_page(
    scene: Scene, conditions: list[Condition]
) -> None:
    await fill(scene)
    reader = scene.reader()

    page = await reader.sync_page(
        scene.spec, window(), conditions, include_deleted=True
    )
    live = await reader.sync_page(scene.spec, window(), conditions)

    hot, last = await scene.hot_sync(window(), conditions)
    assert encode_json(page.rows) == encode_json(hot)
    assert page.rows == hot
    assert page.position == last
    assert live.rows == [entry for entry in hot if entry["deleted_at"] is None]


async def test_an_older_version_that_matches_the_filter_is_not_returned(
    scene: Scene,
) -> None:
    await fill(scene)
    reader = scene.reader()
    old = [
        Condition("event_date", "<=", date(2024, 1, 4)),
        Condition("event_date", ">=", date(2024, 1, 2)),
    ]

    page = await reader.sync_page(scene.spec, window(), old)

    assert [entry["item_id"] for entry in page.rows] == ["i001"]


async def test_deleted_rows_are_hidden_and_a_returned_row_is_not(scene: Scene) -> None:
    await fill(scene)

    page = await scene.reader().sync_page(scene.spec, window())

    found = {entry["item_id"]: entry for entry in page.rows}
    assert "i003" not in found
    assert found["i004"]["label"] == "back"


@pytest.mark.parametrize("size", [1, 3, 5])
async def test_a_walk_can_switch_between_hot_and_cold_at_any_page(
    scene: Scene, size: int
) -> None:
    await fill(scene)
    reader = scene.reader()
    expected, _ = await scene.hot_sync(window())
    seen: list[Row] = []
    token: str | None = None
    pages = 0
    while True:
        at = window(size, decode_cursor(token) if token else None)
        hot, hot_last = await scene.hot_sync(at)
        page = await reader.sync_page(scene.spec, at, include_deleted=True)
        assert page.rows == hot
        assert page.position is not None
        assert hot_last is not None
        assert encode_cursor(page.position) == encode_cursor(hot_last)
        seen += page.rows
        token = encode_cursor(page.position)
        pages += 1
        if not page.rows:
            break
    assert seen == expected
    assert pages > 1


async def test_updated_since_is_inclusive_and_the_lag_hides_new_versions(
    scene: Scene,
) -> None:
    await fill(scene)
    now = datetime.now(UTC)
    await scene.batch(now.strftime("%Y-%m"), [row(1, now, label="too new")])
    reader = scene.reader()

    for at in [
        window(since=FEBRUARY),
        window(since=MARCH + timedelta(microseconds=1)),
        window(lag=3600),
        window(since=datetime.min.replace(tzinfo=UTC)),
    ]:
        page = await reader.sync_page(scene.spec, at, include_deleted=True)
        hot, _ = await scene.hot_sync(at)
        assert page.rows == hot
    held = await reader.sync_page(scene.spec, window(lag=3600))
    assert ("i001", 1) not in {(r["item_id"], r["part_no"]) for r in held.rows}


ORDERINGS = [
    [],
    [Ordering("event_date")],
    [Ordering("event_date", descending=True)],
    [Ordering("event_date", descending=True, nulls_last=True)],
    [Ordering("label")],
    [Ordering("label", descending=True)],
    [Ordering("supplier_cnpj", descending=True, nulls_last=True), Ordering("amount")],
]


@pytest.mark.parametrize("ordering", ORDERINGS)
@pytest.mark.parametrize("limit", [4, ALL])
async def test_a_lookup_equals_the_hot_lookup(
    scene: Scene, ordering: list[Ordering], limit: int
) -> None:
    await fill(scene)
    conditions = [Condition("label", "<=", "z")] if limit == ALL else []
    match = Match(["supplier_cnpj", "source_name"], "fake")

    found = await scene.reader().lookup(
        scene.spec, match, limit=limit, conditions=conditions, ordering=ordering
    )

    query = lookup_query(
        scene.spec, match, limit=limit, conditions=conditions, ordering=ordering
    )
    hot = await scene.pool.fetch(query.sql, *query.args)
    assert found == [record_dict(scene.spec, r, sync=False) for r in hot]
    assert len(found) > 1


async def test_a_lookup_checks_nulls_and_field_names(scene: Scene) -> None:
    await fill(scene)
    reader = scene.reader()
    match = Match(["supplier_cnpj"], SUPPLIER, null_columns=["event_date"])

    found = await reader.lookup(scene.spec, match, limit=ALL)

    assert [entry["item_id"] for entry in found] == ["i005", "i009"]
    with pytest.raises(ValueError, match="row_id"):
        await reader.lookup(scene.spec, match, limit=1, ordering=[Ordering("row_id")])


async def test_a_dataset_without_history_is_an_empty_page(scene: Scene) -> None:
    position = Cursor(MARCH, 7)

    page = await scene.reader().sync_page(scene.spec, window(cursor=position))

    assert page.rows == []
    assert page.position == position


def test_only_months_before_the_page_start_are_skipped() -> None:
    keys = [
        f"history/x/batch_month={month}/{1:026d}.parquet"
        for month in ("2025-12", "2026-01", "2026-02", "2026-03")
    ]
    assert reachable_keys(keys, window()) == keys
    start = datetime(2026, 2, 1, 2, tzinfo=UTC)
    assert reachable_keys(keys, window(since=start)) == keys[1:]
    start = datetime(2026, 2, 2, 1, tzinfo=UTC)
    assert reachable_keys(keys, window(since=start)) == keys[2:]
    assert (
        reachable_keys(keys, window(cursor=Cursor(MARCH, 1), since=JANUARY))
        == (keys[3:])
    )


async def test_skipped_months_are_not_opened(scene: Scene) -> None:
    await fill(scene)
    broken = f"history/{scene.spec.name}/batch_month=2025-01/{99:026d}.parquet"
    scene.lake.put_bytes(f"{scene.root}{broken}", b"not parquet")
    reader = scene.reader()

    page = await reader.sync_page(scene.spec, window(since=MARCH))

    assert [entry["row_id"] for entry in page.rows] == [4, 9, 13]
    with pytest.raises(ApiError) as caught:
        await reader.sync_page(scene.spec, window())
    assert caught.value.problem.slug == "history-unavailable"


def slow(con: duckdb.DuckDBPyConnection, *_: object) -> duckdb.DuckDBPyRelation | None:
    names = ", ".join(
        f"cast(null as {kinds[0]}) as {name}"
        for name, kinds in COLUMNS.items()
        if name != "updated_at"
    )
    return con.sql(SLOW.substitute(names=names))


async def test_a_slow_query_is_interrupted_and_frees_its_slot(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    await fill(scene)
    reader = scene.reader(ColdLimits(timeout_seconds=PROMPT, max_concurrent=1))
    await reader.sync_page(scene.spec, window())
    reader.limits = ColdLimits(timeout_seconds=SHORT, max_concurrent=1)
    ticks = 0

    async def tick() -> None:
        nonlocal ticks
        while True:
            await asyncio.sleep(0.01)
            ticks += 1

    ticker = asyncio.create_task(tick())
    started = time.monotonic()
    with monkeypatch.context() as patch:
        patch.setattr(cold, "history_latest", slow)
        with pytest.raises(ApiError) as caught:
            await reader.sync_page(scene.spec, window())
    ticker.cancel()

    problem = caught.value.problem
    assert (problem.status, problem.slug) == (
        HTTPStatus.GATEWAY_TIMEOUT,
        "history-timeout",
    )
    assert time.monotonic() - started < PROMPT
    assert ticks > PROMPT
    reader.limits = ColdLimits(timeout_seconds=PROMPT, max_concurrent=1)
    page = await reader.sync_page(scene.spec, window())
    assert page.rows


async def test_a_cancelled_request_stops_its_query(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    await fill(scene)
    reader = scene.reader(ColdLimits(timeout_seconds=PROMPT, max_concurrent=1))
    with monkeypatch.context() as patch:
        patch.setattr(cold, "history_latest", slow)
        task = asyncio.create_task(reader.sync_page(scene.spec, window()))
        await asyncio.sleep(SHORT)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert (await reader.sync_page(scene.spec, window())).rows


async def test_requests_over_the_slots_wait_and_then_get_a_503(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader = scene.reader(ColdLimits(timeout_seconds=PROMPT, max_concurrent=1))
    with monkeypatch.context() as patch:
        patch.setattr(cold, "history_latest", slow)
        first = asyncio.create_task(reader.sync_page(scene.spec, window()))
        await asyncio.sleep(0.1)
        reader.limits = ColdLimits(PROMPT, slot_wait_seconds=SHORT)
        started = time.monotonic()
        with pytest.raises(ApiError) as caught:
            await reader.sync_page(scene.spec, window())
        assert time.monotonic() - started < PROMPT / 2
        first.cancel()
        await asyncio.wait({first})

    assert caught.value.problem.slug == "history-busy"
    assert caught.value.problem.status == HTTPStatus.SERVICE_UNAVAILABLE
    assert caught.value.problem.headers == (("Retry-After", "5"),)


async def test_a_request_that_waited_for_its_slot_keeps_its_whole_time_limit(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    await fill(scene)
    limits = ColdLimits(timeout_seconds=1.0, max_concurrent=1)
    reader = scene.reader(limits)
    expected = await reader.sync_page(scene.spec, window())

    def steady(*args: Any) -> Any:
        time.sleep(0.7)
        return history_latest(*args)

    monkeypatch.setattr(cold, "history_latest", steady)
    pages = await asyncio.gather(
        reader.sync_page(scene.spec, window()), reader.sync_page(scene.spec, window())
    )

    assert pages == [expected, expected]


LEAKY_URL = "http://user:hunter2@lake.internal/bucket"


@pytest.mark.parametrize(
    ("error", "slug"),
    [
        (duckdb.IOException(LEAKY_URL), "history-unavailable"),
        (duckdb.OutOfMemoryException(LEAKY_URL), "history-too-large"),
        (EndpointConnectionError(endpoint_url=LEAKY_URL), "history-unavailable"),
    ],
)
async def test_lake_errors_are_api_errors_that_leak_nothing(
    scene: Scene,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: Exception,
    slug: str,
) -> None:
    def fail(*_: object) -> None:
        raise error

    monkeypatch.setattr(cold, "history_latest", fail)
    with caplog.at_level(logging.DEBUG), pytest.raises(ApiError) as caught:
        await scene.reader().sync_page(scene.spec, window())

    problem = caught.value.problem
    assert (problem.status, problem.slug) == (HTTPStatus.SERVICE_UNAVAILABLE, slug)
    assert "hunter2" not in problem.body().decode() + caplog.text


async def test_a_server_without_a_lake_answers_503(scene: Scene) -> None:
    bare = scene.settings.model_copy(update={"lake_access_key": None})
    reader = ColdReader(bare)

    with pytest.raises(ApiError) as caught:
        await reader.sync_page(scene.spec, window())
    await reader.close()

    assert caught.value.problem.slug == "history-unavailable"


async def test_a_query_over_the_memory_limit_is_a_clear_error(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    def huge(
        con: duckdb.DuckDBPyConnection, *_: object
    ) -> duckdb.DuckDBPyRelation | None:
        relation = slow(con)
        assert relation is not None
        relation.create_view("slow_rows")
        return con.sql(
            "select * replace (len(list(updated_at))::varchar as label) "
            "from (select * exclude (label, updated_at), "
            "max(updated_at) over () as updated_at, '' as label from "
            "(select * from slow_rows limit 1)), "
            "(select list(range) as big from range(200000000)) group by all"
        )

    small = scene.settings.model_copy(update={"lake_duckdb_memory_limit": "50MB"})
    reader = ColdReader(small, ColdLimits(timeout_seconds=30), scene.root)
    monkeypatch.setattr(cold, "history_latest", huge)

    with pytest.raises(ApiError) as caught:
        await reader.sync_page(scene.spec, window())
    await reader.close()

    assert caught.value.problem.slug == "history-too-large"


async def test_concurrent_queries_do_not_share_their_rows(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two datasets, and one dataset over two file sets, really at once."""
    await fill(scene)
    other = scene.spec.model_copy(update={"name": f"{scene.spec.name}b"})
    mine = scene.lake.get_bytes(
        f"{scene.root}history/{scene.spec.name}/batch_month=2026-03/{3:026d}.parquet"
    )
    scene.lake.put_bytes(
        f"{scene.root}history/{other.name}/batch_month=2026-03/{3:026d}.parquet", mine
    )
    reader = scene.reader()
    pairs = [
        ((scene.spec, window()), (other, window())),
        ((scene.spec, window()), (scene.spec, window(since=MARCH))),
    ]
    for first, second in pairs:
        alone = [await reader.sync_page(*first), await reader.sync_page(*second)]
        assert alone[0].rows != alone[1].rows
        for _ in range(10):
            barrier = threading.Barrier(2, timeout=PROMPT)

            def meet(*args: Any, at: threading.Barrier = barrier) -> Any:
                latest = history_latest(*args)
                at.wait()
                return latest

            with monkeypatch.context() as patch:
                patch.setattr(cold, "history_latest", meet)
                both = await asyncio.gather(
                    reader.sync_page(*first), reader.sync_page(*second)
                )
            assert both == alone


@pytest.mark.parametrize(
    "error",
    [
        duckdb.FatalException("broken"),
        duckdb.InternalException("broken"),
        duckdb.Error("database has been invalidated because of a previous error"),
    ],
)
async def test_a_fatal_error_replaces_the_connection_but_not_under_a_query(
    scene: Scene, monkeypatch: pytest.MonkeyPatch, error: duckdb.Error
) -> None:
    await fill(scene)
    opened: list[duckdb.DuckDBPyConnection] = []

    def counted(settings: Settings) -> duckdb.DuckDBPyConnection:
        opened.append(connect(settings))
        return opened[-1]

    running, resume = threading.Event(), threading.Event()

    def held(*args: Any) -> Any:
        running.set()
        assert resume.wait(PROMPT)
        return history_latest(*args)

    def fail(*_: object) -> None:
        raise error

    monkeypatch.setattr(cold, "connect", counted)
    reader = scene.reader()
    expected = await reader.sync_page(scene.spec, window())
    with monkeypatch.context() as patch:
        patch.setattr(cold, "history_latest", held)
        survivor = asyncio.create_task(reader.sync_page(scene.spec, window()))
        await asyncio.to_thread(running.wait, PROMPT)
        patch.setattr(cold, "history_latest", fail)
        with pytest.raises(ApiError) as caught:
            await reader.sync_page(scene.spec, window())
    assert caught.value.problem.slug == "history-unavailable"

    assert await reader.sync_page(scene.spec, window()) == expected
    resume.set()
    assert await survivor == expected
    assert len(opened) == len({id(connection) for connection in opened}) == 1 + 1


@pytest.fixture
def silent_endpoint() -> Iterator[str]:
    """A server that accepts connections and never answers."""
    with socket.create_server(("127.0.0.1", 0)) as server:
        yield f"http://127.0.0.1:{server.getsockname()[1]}"


@pytest.mark.parametrize("listed", [False, True])
async def test_a_silent_bucket_frees_the_slot_in_bounded_time(
    scene: Scene, silent_endpoint: str, *, listed: bool
) -> None:
    """The listing hangs, or it works and the file reads hang."""
    await fill(scene)
    broken = scene.settings.model_copy(update={"lake_endpoint_url": silent_endpoint})
    limits = ColdLimits(timeout_seconds=1.0, max_concurrent=1)
    lake = scene.lake if listed else None
    reader = ColdReader(broken, limits, scene.root, lake)
    started = time.monotonic()

    with pytest.raises(ApiError) as caught:
        await reader.sync_page(scene.spec, window())
    await reader.close()

    assert caught.value.problem.slug in {"history-timeout", "history-unavailable"}
    assert time.monotonic() - started < PROMPT


OUT_OF_RANGE: list[tuple[SyncWindow, list[Condition]]] = [
    (window(cursor=Cursor(JANUARY, 2**63)), []),
    (window(cursor=Cursor(JANUARY, 10**60)), []),
    (window(), [Condition("part_no", "=", 2**40)]),
    (window(), [Condition("part_no", ">=", -(10**60))]),
    (window(), [Condition("amount", ">=", Decimal("1e30"))]),
    (window(), [Condition("amount", "<=", Decimal("1e999999"))]),
    (window(), [Condition("amount", "=", Decimal("Infinity"))]),
]


@pytest.mark.parametrize(("at", "conditions"), OUT_OF_RANGE)
async def test_a_value_that_does_not_fit_its_column_is_a_422(
    scene: Scene, at: SyncWindow, conditions: list[Condition]
) -> None:
    await fill(scene)

    with pytest.raises(ApiError) as caught:
        await scene.reader().sync_page(scene.spec, at, conditions)

    problem = caught.value.problem
    assert problem.status == HTTPStatus.UNPROCESSABLE_ENTITY
    assert problem.headers == ()


async def test_a_conversion_error_of_stored_data_is_not_the_clients(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    await fill(scene)

    def corrupt(con: duckdb.DuckDBPyConnection, *args: Any) -> Any:
        latest = history_latest(con, *args)
        assert latest is not None
        return latest.select("* replace (item_id::integer::varchar as item_id)")

    monkeypatch.setattr(cold, "history_latest", corrupt)
    conditions = [Condition("part_no", "=", 1)]
    with pytest.raises(ApiError) as caught:
        await scene.reader().sync_page(scene.spec, window(), conditions)

    problem = caught.value.problem
    assert problem.slug == "history-unavailable"
    assert problem.headers == (("Retry-After", "5"),)


@pytest.mark.parametrize("operator", ["=", "<="])
async def test_a_long_decimal_keeps_its_digits(scene: Scene, operator: str) -> None:
    exact = Decimal("1234567890.1000000000")
    await scene.batch("2026-01", [row(1, JANUARY, amount=exact)])
    conditions = [Condition("amount", operator, Decimal("1234567890.1" + "0" * 40))]

    page = await scene.reader().sync_page(scene.spec, window(), conditions)

    hot, _ = await scene.hot_sync(window(), conditions)
    assert page.rows == hot
    assert [entry["amount"] for entry in page.rows] == [exact]


async def test_a_text_value_on_a_date_column_compares_as_a_date(scene: Scene) -> None:
    await fill(scene)
    reader = scene.reader()
    pages = [
        await reader.sync_page(
            scene.spec, window(), [Condition("event_date", ">=", value)]
        )
        for value in ("2024-01-05", date(2024, 1, 5))
    ]

    assert pages[0].rows
    assert pages[0] == pages[1]


@pytest.mark.parametrize("too_large", [False, True])
async def test_cost_errors_name_what_lowers_the_cost(
    scene: Scene, monkeypatch: pytest.MonkeyPatch, *, too_large: bool
) -> None:
    def fail(*args: Any) -> Any:
        if too_large:
            raise duckdb.OutOfMemoryException
        return slow(*args)

    monkeypatch.setattr(cold, "history_latest", fail)
    with pytest.raises(ApiError) as caught:
        await scene.reader(ColdLimits(SHORT)).sync_page(scene.spec, window())

    problem = caught.value.problem
    assert problem.slug == ("history-too-large" if too_large else "history-timeout")
    assert "Only updated_since or a cursor" in problem.detail
    assert "export" in problem.detail
    assert "Narrow" not in problem.detail
