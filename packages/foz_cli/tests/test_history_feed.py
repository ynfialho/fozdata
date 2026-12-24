"""The full sync feed of the API while ``foz publish``, history and prune run.

The commands write real batches to MinIO and Postgres, and a paid client walks
``GET /v1/datasets/<name>?history=true`` page by page between their steps.
"""

import json
import uuid
from collections.abc import AsyncIterator, Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from http import HTTPStatus
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pytest
from api_testing import call
from api_testing.gold import make_gold
from api_testing.stack import Stack
from fake_source.lake import minio_settings
from foz_api.core.cold import ColdReader
from foz_api.core.query import decode_cursor
from foz_cli.history import HistoryExporter, HistoryStores
from foz_cli.prune import Pruner, PruneStores
from foz_cli.publish import Publisher, Stores
from foz_cli.transform import new_lake_id
from foz_common.settings import Settings
from foz_datasets.registry import DatasetRegistry, DatasetSpec, HotWindow
from foz_lake import LakeClient, publish_silver
from foz_lake.duckdb import connect, lake_url
from foz_lake.history import history_keys, history_latest
from psycopg import Connection, sql

pytestmark = pytest.mark.anyio

OLD = date(2020, 1, 1)
FIELDS = ("item_id", "label", "event_at", "source_name", "source_record_id", "run_id")
CANDIDATES = (
    "copy (select item_id, label, event_at, 'fake' as source_name, "
    "item_id as source_record_id, 'r1' as run_id, md5(label || event_at::varchar) "
    "as row_hash from rows) to ? (format parquet)"
)
TABLE = (
    "create table {} (item_id text primary key, label text, event_at date, "
    "source_name text, source_record_id text, run_id text, row_hash text, "
    "row_id bigint not null, updated_at timestamptz not null, deleted_at timestamptz)"
)
Row = dict[str, Any]
Labels = dict[str, tuple[str, date]]


@dataclass
class World:
    """One windowed dataset, fed by the real commands and read over HTTP."""

    spec: DatasetSpec
    stack: Stack
    db: Connection[Any]
    lake: LakeClient
    settings: Settings
    root: str
    tmp: Path
    key: str = ""
    rows: Labels = field(default_factory=Labels)

    def change(self, *gone: str, **rows: tuple[str, date]) -> None:
        self.rows = {k: v for k, v in self.rows.items() if k not in gone} | rows

    def publish(self) -> None:
        path = self.tmp / f"{uuid.uuid4().hex}.parquet"
        with duckdb.connect() as con:
            con.execute("create table rows (item_id text, label text, event_at date)")
            values = [(key, *value) for key, value in self.rows.items()]
            con.executemany("insert into rows values (?, ?, ?)", values)
            con.execute(CANDIDATES, [str(path)])
        run_id = new_lake_id()
        key = f"{self.root}gold/_runs/{run_id}/{self.spec.name}.parquet"
        self.lake.put_bytes(key, path.read_bytes())
        publish_silver(self.lake, run_id, new_lake_id, self.root)
        with connect(self.settings) as duck:
            stores = Stores(self.lake, duck, self.db, self.url, root=self.root)
            Publisher(self.spec, stores).publish(
                allow_mass_delete=True, allow_cold_rewrite=True
            )

    def url(self, key: str) -> str:
        return lake_url(self.settings, key)

    def export(self) -> None:
        with connect(self.settings) as duck:
            stores = HistoryStores(self.lake, duck, self.url, root=self.root)
            HistoryExporter(self.spec, stores).export()

    def backfill(self) -> None:
        with connect(self.settings) as duck:
            stores = HistoryStores(self.lake, duck, self.url, root=self.root)
            HistoryExporter(self.spec, stores).backfill(self.db)

    def prune(self) -> None:
        with connect(self.settings) as duck:
            stores = PruneStores(self.lake, duck, self.db, self.url, root=self.root)
            Pruner(self.spec, stores).prune()

    def daily(self) -> None:
        for step in (self.publish, self.export, self.backfill, self.prune):
            step()

    def hot_ids(self) -> list[str]:
        query = sql.SQL("select item_id from {} order by item_id").format(
            sql.Identifier("gold", self.spec.name)
        )
        return [str(row[0]) for row in self.db.execute(query)]

    def latest(self) -> dict[str, tuple[str, int, datetime, bool]]:
        with connect(self.settings) as duck:
            relation = history_latest(
                duck,
                [
                    f"{self.root}{key}"
                    for key in history_keys(self.lake, self.spec.name, self.root)
                ],
                self.spec.primary_key,
                self.url,
            )
            assert relation is not None
            found = relation.select(
                "item_id, label, row_id, updated_at, deleted_at is not null as gone"
            ).fetchall()
        return {row[0]: (row[1], row[2], row[3], row[4]) for row in found}

    async def page(self, query: str, *, ndjson: bool = False) -> dict[str, Any]:
        headers = [("accept", "application/x-ndjson")] if ndjson else []
        path = f"/v1/datasets/{self.spec.name}?{query}"
        reply = await call(self.stack.app, path, key=self.key, headers=headers)
        assert reply.status == HTTPStatus.OK, reply.body
        if not ndjson:
            return reply.json()
        *lines, last = [json.loads(line) for line in reply.body.splitlines()]
        return {"data": lines, **last["_meta"]}

    async def drain(self, query: str, size: int = 100) -> tuple[list[Row], str]:
        rows: list[Row] = []
        while True:
            body = await self.page(f"limit={size}&{query}")
            rows += body["data"]
            query = f"cursor={body['next_cursor']}"
            if not body["has_more"]:
                return rows, query


@pytest.fixture(scope="module")
def settings() -> Settings:
    with pytest.MonkeyPatch.context() as patch:
        return minio_settings(patch)


@pytest.fixture
def scratch(billing_db: str) -> Iterator[Connection[Any]]:
    with psycopg.connect(billing_db, autocommit=True) as connection:
        yield connection


@pytest.fixture
async def world(
    stack: Stack,
    scratch: Connection[Any],
    minio: LakeClient,
    settings: Settings,
    tmp_path: Path,
) -> AsyncIterator[World]:
    name = f"f{uuid.uuid4().hex[:12]}"
    spec = DatasetSpec(
        name=name,
        table=f"gold.{name}",
        primary_key=("item_id",),
        filters=("item_id", "event_at"),
        fields=FIELDS,
        min_plan="free",
        sources=("fake",),
        license="test",
        attribution="test",
        redistributable=False,
        hot_window=HotWindow(column="event_at", months=12, null_is_hot=False),
    )
    root = f"tests/feed/{uuid.uuid4().hex}/"
    cold = ColdReader(settings, root=root)
    gold = await make_gold(stack, registry=DatasetRegistry([spec]), cold=cold)
    gold.feeds.clock = lambda: datetime.now(UTC)
    table = sql.Identifier("gold", name)
    scratch.execute(sql.SQL("drop table {}").format(table))
    scratch.execute(sql.SQL(TABLE).format(table))
    sequence = sql.Identifier("gold", f"{name}_row_id_seq")
    scratch.execute(sql.SQL("create sequence {}").format(sequence))
    issued = await stack.key("pro")
    try:
        yield World(
            spec, stack, scratch, minio, settings, root, tmp_path, key=issued.key
        )
    finally:
        await cold.close()


def today() -> date:
    return datetime.now(UTC).date()


def positions(rows: Sequence[Row]) -> list[tuple[datetime, int]]:
    return [(datetime.fromisoformat(r["updated_at"]), r["row_id"]) for r in rows]


def first_day(world: World) -> None:
    for number in range(4):
        world.change(**{f"hot{number}": ("v1", today())})
        world.change(**{f"old{number}": ("v1", OLD)})
    world.daily()


@pytest.mark.parametrize("size", [1, 3, 5])
async def test_a_full_walk_loses_and_repeats_nothing_while_the_commands_run(
    world: World, size: int
) -> None:
    first_day(world)
    assert world.hot_ids() == ["hot0", "hot1", "hot2", "hot3"]

    def second_day() -> None:
        world.change("old1", old0=("v2", OLD), hot0=("v2", today()), late=("new", OLD))
        world.publish()

    def third_day() -> None:
        world.change("hot1", old2=("v3", OLD), later=("new", OLD), hot9=("v1", today()))
        world.publish()

    steps: list[Callable[[], None]] = [
        second_day,
        world.export,
        world.backfill,
        world.prune,
        third_day,
        world.export,
        world.backfill,
        world.prune,
    ]
    received: list[Row] = []
    query = "history=true"
    while True:
        body = await world.page(f"limit={size}&{query}")
        received += body["data"]
        query = f"cursor={body['next_cursor']}"
        if not steps and not body["has_more"]:
            break
        if steps:
            steps.pop(0)()

    at = positions(received)
    assert at == sorted(set(at))
    held = {
        row["item_id"]: (
            row["label"],
            row["row_id"],
            datetime.fromisoformat(row["updated_at"]),
            row["deleted_at"] is not None,
        )
        for row in received
    }
    assert held == world.latest()
    assert {key for key, value in held.items() if value[3]} == {"old1", "hot1"}
    assert {key: held[key][0] for key in ("late", "later", "old2")} == {
        "late": "new",
        "later": "new",
        "old2": "v3",
    }
    assert "late" not in world.hot_ids()


async def test_the_full_feed_stays_below_a_batch_not_exported(world: World) -> None:
    first_day(world)
    rows, query = await world.drain("history=true")
    assert len(rows) == len(world.rows)
    world.change(late=("new", OLD), hot0=("v2", today()))
    world.publish()
    world.backfill()

    waiting, query = await world.drain(query)
    assert waiting == []
    world.export()
    world.backfill()
    arrived, _ = await world.drain(query)

    assert sorted(row["item_id"] for row in arrived) == ["hot0", "late"]


async def test_a_version_above_the_watermark_does_not_hide_the_one_below(
    world: World,
) -> None:
    first_day(world)
    before, query = await world.drain("history=true", 3)
    half = await world.page("history=true&limit=3")
    world.change("old1", old0=("v2", date(2026, 12, 1)), hot0=("v2", today()))
    world.publish()
    world.export()

    fresh, _ = await world.drain("history=true", 3)
    resumed, resumed_query = await world.drain(f"cursor={half['next_cursor']}", 3)
    filtered, _ = await world.drain("event_at__lte=2020-01-01")
    waiting, query = await world.drain(query)
    assert fresh == before
    assert [*half["data"], *resumed] == before
    assert [row["item_id"] for row in filtered] == ["old0", "old1", "old2", "old3"]
    assert waiting == []

    world.backfill()
    for start in (query, resumed_query):
        arrived, end = await world.drain(start, 1)
        found = {
            row["item_id"]: (row["label"], row["deleted_at"] is None) for row in arrived
        }
        assert len(arrived) == len(found)
        assert found == {
            "hot0": ("v2", True),
            "old0": ("v2", True),
            "old1": ("v1", False),
        }
        assert (await world.drain(end))[0] == []


async def test_a_filter_before_the_window_reads_history(world: World) -> None:
    first_day(world)

    everything = await world.page("event_at__gte=2019-01-01")
    old = await world.page("event_at=2020-01-01", ndjson=True)
    recent = await world.page("")

    assert everything["coverage"]["scope"] == old["coverage"]["scope"] == "full"
    assert len(everything["data"]) == len(world.rows)
    assert {row["item_id"][:3] for row in old["data"]} == {"old"}
    assert decode_cursor(old["next_cursor"]).full
    assert recent["coverage"]["partial"] is True
    assert {row["item_id"][:3] for row in recent["data"]} == {"hot"}


async def test_a_full_walk_started_on_postgres_goes_on_in_history(
    world: World,
) -> None:
    table = sql.Identifier("gold", world.spec.name)
    for number, day in enumerate([OLD, OLD, today(), OLD], start=1):
        world.change(**{f"k{number}": ("v1", day)})
        world.db.execute(
            sql.SQL(
                "insert into {} values (%s, 'v1', %s, 'fake', %s, 'r1', "
                "md5('v1' || %s::text), %s, now(), null)"
            ).format(table),
            (f"k{number}", day, f"k{number}", day, number),
        )
    started = await world.page("history=true&limit=2")
    assert started["coverage"]["through"] is None

    world.daily()
    assert world.hot_ids() == ["k3"]
    rest, _ = await world.drain(f"cursor={started['next_cursor']}")

    seen = [row["item_id"] for row in [*started["data"], *rest]]
    assert seen == ["k1", "k2", "k3", "k4"]
