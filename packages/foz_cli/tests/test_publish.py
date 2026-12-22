"""Tests for ``foz publish``: gold candidates on MinIO to a scratch gold table.

Every test writes its candidates under a unique lake prefix and publishes into
its own ``gold.p<hex>`` table on the compose Postgres, so tests never share
rows, sequences or batch records.
"""

import json
import threading
import time
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

import duckdb
import pytest
from click.testing import CliRunner
from fake_source.database import connect_postgres
from fake_source.lake import minio_settings
from foz_cli.main import FozGroup
from foz_cli.publish import (
    BATCH_LOG,
    ColdRewriteError,
    ConcurrentPublishError,
    MassDeleteError,
    Publisher,
    PublishError,
    PublishResult,
    PublishTools,
    RowIdMismatchError,
    Stores,
    UncommittedBatchError,
    hot_condition,
    publish_command,
)
from foz_cli.transform import PREFIX_VARIABLE, new_lake_id
from foz_common.clock import local_date, zone_of
from foz_common.settings import Settings
from foz_datasets.registry import (
    DatasetRegistry,
    DatasetSpec,
    HotWindow,
    PrunedWith,
)
from foz_lake import LakeClient, publish_silver
from foz_lake.duckdb import connect, lake_url
from foz_lake.history import (
    ABANDONED,
    COMMITTED,
    BatchRecord,
    batch_records,
    staging_batches,
    staging_key,
    uncommitted_batches,
    write_batch_record,
)
from foz_lake.silver import ULID_DIGITS, ulid_time
from interleave import BEFORE_BATCH_RECORD, BEFORE_STAGING, Interleaved
from psycopg import Connection, OperationalError, sql

FIELDS = ("item_id", "label", "event_date", "source_name", "source_record_id", "run_id")
EXIT_FAILED = 1
EXIT_USAGE = 2
SAO_PAULO = zone_of("America/Sao_Paulo")
TWO = 2
THREE = 3
SEEDED_ID = 5
SEQUENCE_START = 40

HISTORY_ROW_ID = 7
Row = tuple[str | None, str | None, date | None]
CANDIDATE_COLUMNS = (
    "select item_id, label, event_date, 'fake' as source_name, "
    "item_id as source_record_id, 'r1' as run_id, "
    "md5(coalesce(label, '~') || coalesce(event_date::varchar, '~')) as row_hash"
)
CANDIDATES = f"copy ({CANDIDATE_COLUMNS} from rows) to ? (format parquet)"
VERSIONS = (
    f"copy ({CANDIDATE_COLUMNS}, {HISTORY_ROW_ID}::bigint as row_id, "
    "now() as updated_at, null::timestamptz as deleted_at from rows) "
    "to ? (format parquet)"
)


@pytest.fixture(scope="module")
def settings() -> Settings:
    with pytest.MonkeyPatch.context() as patch:
        return minio_settings(patch)


@pytest.fixture
def db() -> Iterator[Connection[Any]]:
    connection = connect_postgres()
    with connection:
        yield connection


def make_spec(name: str, window: HotWindow | None) -> DatasetSpec:
    return DatasetSpec(
        name=name,
        table=f"gold.{name}",
        primary_key=("item_id",),
        fields=FIELDS,
        min_plan="free",
        sources=("fake",),
        license="test",
        attribution="test",
        redistributable=False,
        hot_window=window,
    )


def today() -> date:
    return datetime.now(UTC).date()


def window_start() -> date:
    return HotWindow(column="event_date", null_is_hot=False).window_start(
        datetime.now(UTC), SAO_PAULO
    )


def recent(days: int = 0) -> date:
    return today() - timedelta(days=days)


@dataclass
class Scene:
    spec: DatasetSpec
    lake: LakeClient
    settings: Settings
    db: Connection[Any]
    root: str
    tmp: Path
    parent: DatasetSpec | None = None

    @property
    def table(self) -> sql.Identifier:
        return sql.Identifier("gold", self.spec.name)

    def stores(self, duck: duckdb.DuckDBPyConnection) -> Stores:
        return Stores(
            lake=self.lake,
            duck=duck,
            postgres=self.db,
            url=lambda key: lake_url(self.settings, key),
            root=self.root,
        )

    def parquet(
        self, rows: Sequence[Row], name: str, *, versions: bool = False
    ) -> Path:
        path = self.tmp / f"{name}-{uuid.uuid4().hex[:6]}.parquet"
        con = duckdb.connect()
        con.execute(
            "create table rows (item_id varchar, label varchar, event_date date)"
        )
        if rows:
            con.executemany("insert into rows values (?, ?, ?)", rows)
        con.execute(VERSIONS if versions else CANDIDATES, [str(path)])
        con.close()
        return path

    def candidates(self, rows: Sequence[Row]) -> None:
        run_id = new_lake_id()
        path = self.parquet(rows, "candidates")
        key = f"{self.root}gold/_runs/{run_id}/{self.spec.name}.parquet"
        self.lake.put_bytes(key, path.read_bytes())
        publish_silver(self.lake, run_id, new_lake_id, self.root)

    def publish(
        self,
        rows: Sequence[Row] | None = None,
        *,
        allow_mass_delete: bool = False,
        allow_cold_rewrite: bool = False,
    ) -> PublishResult:
        if rows is not None:
            self.candidates(rows)
        with connect(self.settings) as duck:
            publisher = Publisher(self.spec, self.stores(duck), self.parent)
            return publisher.publish(
                allow_mass_delete=allow_mass_delete,
                allow_cold_rewrite=allow_cold_rewrite,
            )

    def resolve(self, batch_id: str) -> str:
        with connect(self.settings) as duck:
            return Publisher(self.spec, self.stores(duck)).resolve(batch_id)

    def rows(self) -> dict[str, tuple[Any, ...]]:
        found = self.db.execute(
            sql.SQL(
                "select item_id, row_id, label, event_date, updated_at, deleted_at "
                "from {} order by item_id"
            ).format(self.table)
        ).fetchall()
        return {str(row[0]): tuple(row[1:]) for row in found}

    def staged(self, batch_id: str) -> list[tuple[Any, ...]]:
        key = f"{self.root}{staging_key(self.spec.name, batch_id)}"
        path = self.tmp / f"{batch_id}.parquet"
        path.write_bytes(self.lake.get_bytes(key))
        con = duckdb.connect()
        rows = con.execute(
            "select item_id, row_id, label, deleted_at is not null "
            "from read_parquet(?) order by item_id",
            [str(path)],
        ).fetchall()
        con.close()
        return rows

    def sequence(self) -> int:
        row = self.db.execute(
            sql.SQL("select last_value from {}").format(
                sql.Identifier("gold", f"{self.spec.name}_row_id_seq")
            )
        ).fetchone()
        assert row is not None
        return int(row[0])

    def seed(self, item_id: str, row_id: int, label: str, day: date | None) -> None:
        self.db.execute(
            sql.SQL(
                "insert into {} (item_id, label, event_date, source_name, "
                "source_record_id, run_id, row_hash, row_id, updated_at) values "
                "(%s, %s, %s, 'fake', %s, 'r0', "
                "md5(coalesce(%s, '~') || coalesce(%s::text, '~')), %s, "
                "now() - interval '1 day')"
            ).format(self.table),
            (item_id, label, day, item_id, label, day, row_id),
        )


def create_table(
    db: Connection[Any],
    name: str,
    *,
    strict_label: bool,
    lean: bool = False,
    label_type: Literal["text", "numeric"] = "text",
) -> None:
    table = sql.Identifier("gold", name)
    db.execute("create schema if not exists gold")
    db.execute(
        sql.SQL(
            "create table {} (item_id text, label {} {}, event_date date, "
            "source_name text, source_record_id text, {} row_hash text, "
            "row_id bigint not null, updated_at timestamptz not null, "
            "deleted_at timestamptz)"
        ).format(
            table,
            sql.SQL(label_type),
            sql.SQL("not null" if strict_label else ""),
            sql.SQL("" if lean else "run_id text,"),
        )
    )
    db.execute(
        sql.SQL("create unique index on {} (item_id)").format(table),
    )
    db.execute(
        sql.SQL("create sequence {}").format(
            sql.Identifier("gold", f"{name}_row_id_seq")
        )
    )


def drop_table(db: Connection[Any], name: str) -> None:
    db.execute(sql.SQL("drop table if exists {}").format(sql.Identifier("gold", name)))
    db.execute(
        sql.SQL("drop sequence if exists {}").format(
            sql.Identifier("gold", f"{name}_row_id_seq")
        )
    )


def build_scene(
    request: pytest.FixtureRequest,
    window: HotWindow | None,
    *,
    strict_label: bool = False,
    lean: bool = False,
    label_type: Literal["text", "numeric"] = "text",
) -> Iterator[Scene]:
    name = f"p{uuid.uuid4().hex[:12]}"
    lake = request.getfixturevalue("minio")
    settings = request.getfixturevalue("settings")
    db = request.getfixturevalue("db")
    tmp_path = request.getfixturevalue("tmp_path")
    create_table(db, name, strict_label=strict_label, lean=lean, label_type=label_type)
    try:
        yield Scene(
            spec=make_spec(name, window),
            lake=lake,
            settings=settings,
            db=db,
            root=f"tests/publish/{uuid.uuid4().hex}/",
            tmp=tmp_path,
        )
    finally:
        drop_table(db, name)


@pytest.fixture
def scene(request: pytest.FixtureRequest) -> Iterator[Scene]:
    window = HotWindow(column="event_date", months=12, null_is_hot=True)
    yield from build_scene(request, window)


@pytest.fixture
def cold_nulls(request: pytest.FixtureRequest) -> Iterator[Scene]:
    window = HotWindow(column="event_date", months=12, null_is_hot=False)
    yield from build_scene(request, window)


@pytest.fixture
def strict(request: pytest.FixtureRequest) -> Iterator[Scene]:
    yield from build_scene(request, None, strict_label=True)


@pytest.fixture
def lean(request: pytest.FixtureRequest) -> Iterator[Scene]:
    yield from build_scene(request, None, lean=True)


@pytest.fixture
def numeric(request: pytest.FixtureRequest) -> Iterator[Scene]:
    yield from build_scene(request, None, label_type="numeric")


@pytest.fixture
def follower(request: pytest.FixtureRequest, scene: Scene) -> Iterator[Scene]:
    name = f"f{uuid.uuid4().hex[:12]}"
    create_table(scene.db, name, strict_label=False)
    link = PrunedWith(dataset=scene.spec.name, columns=("item_id",))
    try:
        yield Scene(
            spec=make_spec(name, None).model_copy(update={"pruned_with": link}),
            lake=scene.lake,
            settings=scene.settings,
            db=scene.db,
            root=scene.root,
            tmp=scene.tmp,
            parent=scene.spec,
        )
    finally:
        drop_table(scene.db, name)


class CrashingPublisher(Publisher):
    """Dies after the Postgres commit, before the committed record is written."""

    def _record(
        self,
        batch_id: str,
        status: str,
        last_row_id: int,
        rows: int,
        base: str | None,
    ) -> None:
        if status == COMMITTED:
            msg = "crashed after the commit"
            raise RuntimeError(msg)
        super()._record(batch_id, ABANDONED, last_row_id, rows, base)


def crash(scene: Scene, rows: Sequence[Row]) -> str:
    scene.candidates(rows)
    with connect(scene.settings) as duck:
        publisher = CrashingPublisher(scene.spec, scene.stores(duck))
        with pytest.raises(RuntimeError, match="crashed"):
            publisher.publish(allow_mass_delete=True)
    (batch_id,) = uncommitted_batches(
        scene.lake,
        scene.spec.name,
        batch_records(scene.lake, scene.spec.name, scene.root),
        scene.root,
    )
    return batch_id


def many(count: int) -> list[Row]:
    return [(f"k{index:03d}", f"label {index}", recent()) for index in range(count)]


def test_new_keys_are_inserted_with_new_row_ids(scene: Scene) -> None:
    result = scene.publish([("a", "one", recent()), ("b", "two", recent(3))])

    assert (result.inserted, result.changed, result.deleted) == (2, 0, 0)
    assert result.postgres_rows == TWO
    assert result.batch_id is not None
    rows = scene.rows()
    assert [rows["a"][0], rows["b"][0]] == [1, 2]
    assert rows["a"][3] == rows["b"][3]
    assert all(row[4] is None for row in rows.values())
    assert scene.staged(result.batch_id) == [
        ("a", 1, "one", False),
        ("b", 2, "two", False),
    ]
    (record,) = batch_records(scene.lake, scene.spec.name, scene.root)
    assert (record.batch_id, record.status, record.last_row_id, record.rows) == (
        result.batch_id,
        COMMITTED,
        2,
        2,
    )
    assert scene.sequence() >= TWO


def test_replaying_the_same_candidates_changes_nothing(scene: Scene) -> None:
    rows = [("a", "one", recent()), ("old", "cold", recent(800))]
    scene.publish(rows)
    before = scene.rows()

    result = scene.publish(rows)

    assert result.batch_id is None
    assert (result.inserted, result.changed, result.deleted) == (0, 0, 0)
    assert scene.rows() == before
    assert len(staging_batches(scene.lake, scene.spec.name, scene.root)) == 1


def test_a_changed_row_keeps_its_row_id_and_alone_moves(scene: Scene) -> None:
    scene.publish([("a", "one", recent()), ("b", "two", recent())])
    before = scene.rows()

    result = scene.publish([("a", "one", recent()), ("b", "TWO", recent())])

    assert (result.inserted, result.changed, result.deleted) == (0, 1, 0)
    after = scene.rows()
    assert after["a"] == before["a"]
    assert after["b"][0] == before["b"][0]
    assert after["b"][1] == "TWO"
    assert after["b"][3] > before["b"][3]


def test_a_vanished_key_is_marked_deleted_and_can_return(scene: Scene) -> None:
    rows = many(30)
    scene.publish(rows)
    before = scene.rows()

    result = scene.publish(rows[1:])

    assert (result.inserted, result.changed, result.deleted) == (0, 0, 1)
    after = scene.rows()
    assert after["k000"][4] is not None
    assert after["k000"][0] == before["k000"][0]
    assert after["k001"] == before["k001"]
    assert result.batch_id is not None
    assert scene.staged(result.batch_id) == [("k000", 1, "label 0", True)]

    back = scene.publish(rows)

    assert (back.inserted, back.changed, back.deleted) == (0, 1, 0)
    assert scene.rows()["k000"][0] == before["k000"][0]
    assert scene.rows()["k000"][4] is None


def test_deleting_more_than_five_percent_needs_the_flag(scene: Scene) -> None:
    rows = many(20)
    scene.publish(rows)
    before = scene.rows()

    with pytest.raises(MassDeleteError, match="delete 2 of 20"):
        scene.publish(rows[2:])

    assert scene.rows() == before
    assert len(staging_batches(scene.lake, scene.spec.name, scene.root)) == 1
    result = scene.publish(allow_mass_delete=True)
    assert result.deleted == TWO


def test_the_hot_window_decides_what_reaches_postgres(scene: Scene) -> None:
    start = window_start()
    rows: list[Row] = [
        ("inside", "x", start),
        ("outside", "y", start - timedelta(days=1)),
        ("undated", "z", None),
    ]

    result = scene.publish(rows)

    assert result.inserted == THREE
    assert result.postgres_rows == TWO
    assert sorted(scene.rows()) == ["inside", "undated"]
    assert result.batch_id is not None
    assert [row[0] for row in scene.staged(result.batch_id)] == [
        "inside",
        "outside",
        "undated",
    ]
    replay = scene.publish(rows)
    assert replay.batch_id is None


def test_undated_rows_are_cold_unless_the_window_says_hot(cold_nulls: Scene) -> None:
    result = cold_nulls.publish([("undated", "z", None), ("dated", "y", recent())])

    assert result.inserted == TWO
    assert sorted(cold_nulls.rows()) == ["dated"]


def test_a_cold_key_already_in_postgres_still_gets_its_changes(scene: Scene) -> None:
    old = recent(900)
    scene.seed("old", 5, "before", old)
    scene.db.execute(
        sql.SQL("select setval({}::regclass, 5)").format(
            sql.Literal(f"gold.{scene.spec.name}_row_id_seq")
        )
    )

    result = scene.publish([("old", "after", old), ("new", "fresh", recent())])

    assert (result.inserted, result.changed) == (1, 1)
    rows = scene.rows()
    assert rows["old"][0] == SEEDED_ID
    assert rows["old"][1] == "after"
    assert rows["new"][0] == SEEDED_ID + 1


def test_the_counter_starts_above_the_postgres_sequence(scene: Scene) -> None:
    scene.seed("a", 1, "one", recent())
    scene.seed("b", 2, "two", recent())
    scene.db.execute(
        sql.SQL("select setval({}::regclass, 40)").format(
            sql.Literal(f"gold.{scene.spec.name}_row_id_seq")
        )
    )

    result = scene.publish(
        [("a", "one", recent()), ("b", "two", recent()), ("c", "three", recent())]
    )

    rows = scene.rows()
    assert [rows[key][0] for key in ("a", "b", "c")] == [1, 2, SEQUENCE_START + 1]
    assert result.last_row_id == SEQUENCE_START + 1
    assert scene.sequence() == SEQUENCE_START + 1


def test_lake_only_versions_keep_their_row_ids(scene: Scene) -> None:
    cold = recent(800)
    first = scene.publish([("cold", "v1", cold)])
    assert scene.rows() == {}

    second = scene.publish([("cold", "v2", cold), ("hot", "h", recent())])

    assert (second.inserted, second.changed) == (1, 1)
    assert scene.rows()["cold"][:2] == (1, "v2")
    assert second.batch_id is not None
    assert first.batch_id is not None
    assert scene.staged(second.batch_id) == [
        ("cold", 1, "v2", False),
        ("hot", 2, "h", False),
    ]
    third = scene.publish([("hot", "h", recent())], allow_mass_delete=True)
    assert third.batch_id is not None
    assert scene.staged(third.batch_id) == [("cold", 1, "v2", True)]
    assert scene.rows()["cold"][4] is not None


def test_history_files_are_known_versions(scene: Scene) -> None:
    batch_id = new_lake_id()
    path = scene.parquet(
        [("h", "kept", recent(700))],
        "history",
        versions=True,
    )
    key = (
        f"{scene.root}history/{scene.spec.name}/batch_month=2026-01/{batch_id}.parquet"
    )
    scene.lake.put_bytes(key, path.read_bytes())

    same = scene.publish([("h", "kept", recent(700))])
    assert same.batch_id is None

    changed = scene.publish(
        [("h", "edited", recent(700)), ("n", "new", recent())],
    )

    assert changed.batch_id is not None
    assert scene.staged(changed.batch_id) == [
        ("h", 7, "edited", False),
        ("n", 8, "new", False),
    ]


def test_an_uncommitted_batch_blocks_until_resolved(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    orphan = crash(scene, [("a", "one", recent()), ("b", "two", recent())])

    with pytest.raises(UncommittedBatchError, match="may still be running"):
        scene.publish()

    assert scene.resolve(orphan) == COMMITTED
    records = batch_records(scene.lake, scene.spec.name, scene.root)
    assert (records[-1].batch_id, records[-1].last_row_id) == (orphan, TWO)
    assert scene.publish().batch_id is None
    with pytest.raises(PublishError, match="not an uncommitted"):
        scene.resolve(orphan)


def test_resolve_finds_a_committed_batch_of_cold_rows_only(scene: Scene) -> None:
    orphan = crash(scene, [("cold", "c", recent(800))])
    assert scene.rows() == {}

    assert scene.resolve(orphan) == COMMITTED

    assert scene.publish().batch_id is None
    again = scene.publish([("cold", "c", recent(800)), ("new", "n", recent(800))])
    assert again.batch_id is not None
    assert scene.staged(again.batch_id) == [("new", TWO, "n", False)]


def test_resolve_waits_for_a_publish_still_in_flight(scene: Scene) -> None:
    first = scene.publish([("a", "one", recent())])
    assert first.batch_id is not None
    orphan = new_lake_id()
    scene.lake.put_bytes(
        f"{scene.root}{staging_key(scene.spec.name, orphan)}",
        scene.lake.get_bytes(
            f"{scene.root}{staging_key(scene.spec.name, first.batch_id)}"
        ),
    )
    outcome: list[str] = []
    with connect_postgres() as holder:
        with holder.transaction():
            holder.execute(
                sql.SQL("lock table {} in share row exclusive mode").format(scene.table)
            )
            worker = threading.Thread(
                target=lambda: outcome.append(scene.resolve(orphan))
            )
            worker.start()
            time.sleep(1)
            assert worker.is_alive()
            holder.execute(
                sql.SQL(
                    "insert into {} (batch_id, dataset, base, last_row_id, rows, "
                    "published_at) values (%s, %s, %s, 1, 1, now())"
                ).format(sql.Identifier("gold", BATCH_LOG)),
                (orphan, scene.spec.name, first.batch_id),
            )
        worker.join(timeout=30)

    assert outcome == [COMMITTED]


def test_resolve_records_a_batch_postgres_never_saw_as_abandoned(
    scene: Scene,
) -> None:
    first = scene.publish([("cold", "c", recent(800))])
    assert first.batch_id is not None
    orphan = new_lake_id()
    copied = scene.lake.get_bytes(
        f"{scene.root}{staging_key(scene.spec.name, first.batch_id)}"
    )
    scene.lake.put_bytes(f"{scene.root}{staging_key(scene.spec.name, orphan)}", copied)

    assert scene.resolve(orphan) == ABANDONED

    statuses = [
        r.status for r in batch_records(scene.lake, scene.spec.name, scene.root)
    ]
    assert statuses == [COMMITTED, ABANDONED]


def test_a_failed_postgres_write_abandons_the_batch(strict: Scene) -> None:
    with pytest.raises(Exception, match="null value"):
        strict.publish([("a", None, recent())])

    (record,) = batch_records(strict.lake, strict.spec.name, strict.root)
    assert record.status == ABANDONED
    assert strict.rows() == {}
    retry = strict.publish([("a", "fixed", recent())])
    assert retry.inserted == 1
    assert strict.rows()["a"][0] == TWO


def test_an_old_current_release_still_publishes(scene: Scene) -> None:
    value = (int((datetime.now(UTC) - timedelta(days=30)).timestamp() * 1000) << 80) | 1
    old = "".join(
        ULID_DIGITS[(value >> (5 * shift)) & 31] for shift in range(25, -1, -1)
    )
    path = scene.parquet([("a", "one", recent())], "candidates")
    scene.lake.put_bytes(
        f"{scene.root}gold/_runs/{old}/{scene.spec.name}.parquet", path.read_bytes()
    )
    release = publish_silver(
        scene.lake, old, new_lake_id, scene.root, now=lambda: ulid_time(old)
    )
    assert release is not None
    assert scene.publish().inserted == 1


def test_publish_without_candidates_or_table_explains(
    scene: Scene, settings: Settings, db: Connection[Any]
) -> None:
    with pytest.raises(PublishError, match="foz transform --target lake"):
        scene.publish()

    missing = Scene(
        make_spec(f"p{uuid.uuid4().hex[:12]}", None),
        scene.lake,
        settings,
        db,
        scene.root,
        scene.tmp,
    )
    missing.candidates([("a", "one", recent())])
    with pytest.raises(PublishError, match="does not exist"):
        missing.publish()


def test_hot_condition_spells_the_window() -> None:
    at = datetime(2026, 12, 18, 15, tzinfo=UTC)
    assert hot_condition(make_spec("x", None), at, SAO_PAULO, "b") == "true"
    hot = HotWindow(column="event_date", months=12, null_is_hot=True)
    assert hot_condition(make_spec("x", hot), at, SAO_PAULO, "b") == (
        '(b."event_date" >= date \'2025-12-01\' or b."event_date" is null)'
    )


def test_hot_condition_uses_the_local_date_not_the_utc_date() -> None:
    at = datetime(2026, 1, 1, 1, 30, tzinfo=UTC)
    hot = HotWindow(column="event_date", months=1, null_is_hot=False)
    spec = make_spec("x", hot)
    assert hot_condition(spec, at, SAO_PAULO, "b") == (
        "b.\"event_date\" >= date '2025-11-01'"
    )
    assert hot_condition(spec, at, UTC, "b") == (
        "b.\"event_date\" >= date '2025-12-01'"
    )


def test_a_publish_that_cannot_reach_postgres_says_so(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = PublishTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec]),
    )

    def unreachable() -> Connection[Any]:
        msg = "connection refused\nsecond line"
        raise OperationalError(msg)

    result = CliRunner().invoke(
        FozGroup(commands={"publish": publish_command(unreachable, tools)}),
        ["publish", scene.spec.name],
    )

    assert result.exit_code == 1
    assert result.output.strip().splitlines() == [
        "Error: cannot connect to Postgres: connection refused"
    ]


def test_the_command_publishes_and_prints_the_result(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene.candidates([("a", "one", recent())])
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = PublishTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec]),
    )
    command = publish_command(connect_postgres, tools)
    runner = CliRunner()

    result = runner.invoke(command, [scene.spec.name])

    assert result.exit_code == 0, result.output
    document = json.loads(result.output.strip().splitlines()[-1])
    assert document["inserted"] == 1
    unknown = runner.invoke(command, ["nope"])
    assert unknown.exit_code == EXIT_USAGE
    assert "unknown dataset" in unknown.output
    scene.candidates([])
    blocked = runner.invoke(command, [scene.spec.name])
    assert blocked.exit_code == EXIT_FAILED
    assert "--allow-mass-delete" in blocked.output
    forced = runner.invoke(command, [scene.spec.name, "--allow-mass-delete"])
    assert forced.exit_code == 0, forced.output
    batch_id = json.loads(forced.output.strip().splitlines()[-1])["batch_id"]
    orphan = new_lake_id()
    scene.lake.put_bytes(
        f"{scene.root}{staging_key(scene.spec.name, orphan)}",
        scene.lake.get_bytes(f"{scene.root}{staging_key(scene.spec.name, batch_id)}"),
    )
    resolved = runner.invoke(command, [scene.spec.name, "--resolve", orphan])
    assert resolved.exit_code == 0, resolved.output
    assert "recorded abandoned" in resolved.output


@pytest.fixture
def no_minimum(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("foz_cli.publish.COLD_REWRITE_MINIMUM", 0)


@pytest.mark.usefixtures("no_minimum")
def test_the_command_needs_the_flag_to_write_back_many_cold_rows(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene.publish([("cold", "one", recent(900))])
    scene.candidates([("cold", "two", recent(900))])
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = PublishTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec]),
    )
    command = publish_command(connect_postgres, tools)
    runner = CliRunner()

    blocked = runner.invoke(command, [scene.spec.name])

    assert blocked.exit_code == EXIT_FAILED
    assert "--allow-cold-rewrite" in blocked.output
    assert len(blocked.output.strip().splitlines()) == 1
    assert scene.rows() == {}
    forced = runner.invoke(command, [scene.spec.name, "--allow-cold-rewrite"])
    assert forced.exit_code == 0, forced.output
    assert scene.rows()["cold"][1] == "two"


@pytest.fixture
def internal(request: pytest.FixtureRequest) -> Iterator[Scene]:
    for built in build_scene(request, None):
        built.spec = built.spec.model_copy(update={"internal": True})
        yield built


def test_the_command_publishes_an_internal_dataset_as_a_full_table(
    internal: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows: list[Row] = [
        ("recent", "x", recent()),
        ("ancient", "y", window_start() - timedelta(days=4000)),
        ("undated", "z", None),
    ]
    internal.candidates(rows)
    monkeypatch.setenv(PREFIX_VARIABLE, internal.root)
    registry = DatasetRegistry([internal.spec])
    assert registry.names() == []
    tools = PublishTools(
        settings=lambda: internal.settings,
        lake=lambda _: internal.lake,
        registry=lambda: registry,
    )

    result = CliRunner().invoke(
        publish_command(connect_postgres, tools), [internal.spec.name]
    )

    assert result.exit_code == 0, result.output
    document = json.loads(result.output.strip().splitlines()[-1])
    assert (document["inserted"], document["postgres_rows"]) == (THREE, THREE)
    assert sorted(internal.rows()) == ["ancient", "recent", "undated"]


class RacingPublisher(Publisher):
    """Writes a rival batch right after the table lock is taken."""

    def __init__(self, scene: Scene, stores: Stores, *, with_record: bool) -> None:
        super().__init__(scene.spec, stores)
        self.scene = scene
        self.with_record = with_record
        self.rival = new_lake_id()

    def _begin(self) -> datetime:
        stamp = super()._begin()
        scene = self.scene
        (base,) = staging_batches(scene.lake, scene.spec.name, scene.root)
        scene.lake.put_bytes(
            f"{scene.root}{staging_key(scene.spec.name, self.rival)}",
            scene.lake.get_bytes(f"{scene.root}{staging_key(scene.spec.name, base)}"),
        )
        if self.with_record:
            write_batch_record(
                scene.lake,
                BatchRecord(self.rival, scene.spec.name, COMMITTED, 1, 1, base),
                scene.root,
            )
        return stamp


@pytest.mark.parametrize("with_record", [True, False])
def test_a_batch_written_while_waiting_for_the_lock_aborts(
    scene: Scene, *, with_record: bool
) -> None:
    first = scene.publish([("a", "one", recent())])
    assert first.batch_id is not None
    scene.candidates([("a", "one", recent()), ("b", "two", recent())])

    with connect(scene.settings) as duck:
        publisher = RacingPublisher(scene, scene.stores(duck), with_record=with_record)
        with pytest.raises(ConcurrentPublishError, match="another publish"):
            publisher.publish()

    assert sorted(scene.rows()) == ["a"]
    assert staging_batches(scene.lake, scene.spec.name, scene.root) == sorted(
        [first.batch_id, publisher.rival]
    )


def test_a_null_key_in_the_candidates_is_rejected(scene: Scene) -> None:
    with pytest.raises(PublishError, match="null primary key"):
        scene.publish([("a", "one", recent()), (None, "two", recent())])

    assert scene.rows() == {}
    assert staging_batches(scene.lake, scene.spec.name, scene.root) == []


def test_a_postgres_deletion_reads_only_the_columns_postgres_has(
    lean: Scene,
) -> None:
    lean.db.execute(
        sql.SQL(
            "insert into {} (item_id, label, event_date, source_name, "
            "source_record_id, row_hash, row_id, updated_at) values "
            "('a', 'before', null, 'fake', 'a', 'h', %s, now() - interval '1 day')"
        ).format(lean.table),
        (SEEDED_ID,),
    )

    result = lean.publish([("b", "two", recent())], allow_mass_delete=True)

    assert (result.inserted, result.changed, result.deleted) == (1, 0, 1)
    rows = lean.rows()
    assert rows["a"][0] == SEEDED_ID
    assert rows["a"][4] is not None
    assert result.batch_id is not None
    assert lean.staged(result.batch_id) == [
        ("a", SEEDED_ID, "before", True),
        ("b", SEEDED_ID + 1, "two", False),
    ]


def test_a_key_postgres_holds_under_another_row_id_fails_loudly(
    scene: Scene,
) -> None:
    path = scene.parquet([("h", "kept", recent())], "history", versions=True)
    key = (
        f"{scene.root}history/{scene.spec.name}/batch_month=2026-01/"
        f"{new_lake_id()}.parquet"
    )
    scene.lake.put_bytes(key, path.read_bytes())
    scene.seed("h", SEEDED_ID, "kept", recent())
    before = scene.rows()

    with pytest.raises(RowIdMismatchError, match="another in the lake"):
        scene.publish([("h", "edited", recent())])

    assert scene.rows() == before
    assert staging_batches(scene.lake, scene.spec.name, scene.root) == []


class StampedPublisher(Publisher):
    """Publishes at a fixed Postgres stamp."""

    def __init__(self, spec: DatasetSpec, stores: Stores, stamp: datetime) -> None:
        super().__init__(spec, stores)
        self.stamp = stamp

    def _begin(self) -> datetime:
        super()._begin()
        return self.stamp


def test_the_hot_window_follows_the_local_date_near_midnight(scene: Scene) -> None:
    stamp = datetime(2027, 1, 1, 1, 0, tzinfo=UTC)
    assert local_date(stamp, SAO_PAULO) == date(2026, 12, 31)
    scene.candidates(
        [("oldest", "x", date(2025, 12, 15)), ("older", "y", date(2025, 11, 30))]
    )

    with connect(scene.settings) as duck:
        result = StampedPublisher(scene.spec, scene.stores(duck), stamp).publish()

    assert result.inserted == TWO
    assert sorted(scene.rows()) == ["oldest"]


def test_postgres_values_are_cast_to_the_candidate_types(numeric: Scene) -> None:
    numeric.db.execute(
        sql.SQL(
            "insert into {} (item_id, label, event_date, source_name, "
            "source_record_id, run_id, row_hash, row_id, updated_at) values "
            "('a', 12.5, null, 'fake', 'a', 'r0', 'h', %s, "
            "now() - interval '1 day')"
        ).format(numeric.table),
        (SEEDED_ID,),
    )

    result = numeric.publish([("b", "7", recent())], allow_mass_delete=True)

    assert (result.inserted, result.deleted) == (1, 1)
    assert numeric.rows()["a"][1] == Decimal("12.5")
    assert result.batch_id is not None
    assert numeric.staged(result.batch_id) == [
        ("a", SEEDED_ID, "12.5", True),
        ("b", SEEDED_ID + 1, "7", False),
    ]


def test_a_silver_publish_landing_mid_publish_waits_for_the_next_one(
    scene: Scene,
) -> None:
    scene.publish([("a", "one", recent())])
    scene.candidates([("a", "one", recent()), ("b", "two", recent())])
    lake = Interleaved(scene.lake, scene.root)
    lake.at(
        BEFORE_STAGING,
        lambda: scene.candidates(
            [("a", "one", recent()), ("b", "two", recent()), ("c", "three", recent())]
        ),
    )

    with connect(scene.settings) as duck:
        stores = replace(scene.stores(duck), lake=lake)
        result = Publisher(scene.spec, stores).publish()

    lake.assert_all_fired()
    assert result.inserted == 1
    assert sorted(scene.rows()) == ["a", "b"]
    assert scene.publish().inserted == 1
    assert sorted(scene.rows()) == ["a", "b", "c"]
    statuses = [
        record.status
        for record in batch_records(scene.lake, scene.spec.name, scene.root)
    ]
    assert statuses == [COMMITTED] * THREE


def test_resolve_is_unaffected_by_a_silver_publish_landing_meanwhile(
    scene: Scene,
) -> None:
    orphan = crash(scene, [("a", "one", recent())])
    lake = Interleaved(scene.lake, scene.root)
    lake.at(
        BEFORE_BATCH_RECORD,
        lambda: scene.candidates([("a", "one", recent()), ("b", "two", recent())]),
    )

    with connect(scene.settings) as duck:
        stores = replace(scene.stores(duck), lake=lake)
        outcome = Publisher(scene.spec, stores).resolve(orphan)

    lake.assert_all_fired()
    assert outcome == COMMITTED
    assert sorted(scene.rows()) == ["a"]
    assert scene.publish().inserted == 1
    assert sorted(scene.rows()) == ["a", "b"]


def test_rows_are_written_before_their_parent_is_in_the_lake(
    follower: Scene,
) -> None:
    result = follower.publish([("early", "e", recent())], allow_mass_delete=True)

    assert result.inserted == 1
    assert sorted(follower.rows()) == ["early"]


def test_rows_of_a_hot_parent_are_written(scene: Scene, follower: Scene) -> None:
    scene.candidates([("hot", "h", recent()), ("undated", "u", None)])

    follower.publish(
        [("hot", "a", recent()), ("undated", "b", None)], allow_mass_delete=True
    )

    assert sorted(follower.rows()) == ["hot", "undated"]


def test_rows_of_a_cold_parent_are_not_written(scene: Scene, follower: Scene) -> None:
    scene.candidates([("cold", "c", recent(900)), ("hot", "h", recent())])

    result = follower.publish(
        [("cold", "a", recent()), ("hot", "b", recent())], allow_mass_delete=True
    )

    assert result.inserted == TWO
    assert result.postgres_rows == 1
    assert sorted(follower.rows()) == ["hot"]
    assert result.batch_id is not None
    assert [row[0] for row in follower.staged(result.batch_id)] == ["cold", "hot"]


def test_a_cold_parent_with_a_null_window_follows_null_is_hot(
    scene: Scene, follower: Scene
) -> None:
    scene.candidates([("undated", "u", None)])
    cold_nulls = HotWindow(column="event_date", months=12, null_is_hot=False)
    follower.parent = scene.spec.model_copy(update={"hot_window": cold_nulls})

    follower.publish([("undated", "a", recent())], allow_mass_delete=True)

    assert follower.rows() == {}


def test_a_deleted_parent_keeps_its_rows_out(scene: Scene, follower: Scene) -> None:
    scene.publish([("gone", "g", recent()), ("kept", "k", recent())])
    scene.publish([("kept", "k", recent())], allow_mass_delete=True)

    follower.publish(
        [("gone", "a", recent()), ("kept", "b", recent())], allow_mass_delete=True
    )

    assert sorted(follower.rows()) == ["kept"]


def test_a_parent_back_in_the_window_but_not_in_postgres_lets_only_changes_through(
    scene: Scene, follower: Scene
) -> None:
    scene.candidates([("back", "b", recent(900)), ("same", "s", recent(900))])
    follower.publish(
        [("back", "one", recent()), ("same", "one", recent())], allow_mass_delete=True
    )
    assert follower.rows() == {}
    scene.candidates(
        [("back", "b", recent()), ("same", "s", recent()), ("fresh", "f", recent())]
    )

    follower.publish(
        [
            ("back", "two", recent()),
            ("same", "one", recent()),
            ("fresh", "new", recent()),
        ],
        allow_mass_delete=True,
    )

    assert sorted(follower.rows()) == ["back", "fresh"]


def test_a_row_already_in_postgres_still_gets_its_changes_without_a_parent(
    scene: Scene, follower: Scene
) -> None:
    follower.seed("kept", 1, "before", recent())

    follower.publish([("kept", "after", recent())], allow_mass_delete=True)

    assert follower.rows()["kept"][1] == "after"


def test_a_parent_back_in_postgres_gets_its_unchanged_rows_reconciled(
    scene: Scene, follower: Scene
) -> None:
    scene.candidates([("back", "b", recent(900))])
    follower.publish([("back", "one", recent())], allow_mass_delete=True)
    assert follower.rows() == {}
    scene.publish([("back", "b", recent())])

    result = follower.publish(allow_mass_delete=True)

    assert (result.inserted, result.changed, result.postgres_rows) == (0, 1, 1)
    row = follower.rows()["back"]
    assert row[1] == "one"
    again = follower.publish(allow_mass_delete=True)
    assert again.batch_id is None


def test_children_pruned_before_the_parent_came_back_are_reconciled(
    scene: Scene, follower: Scene
) -> None:
    scene.publish([("p", "x", recent())])
    follower.publish([("p", "kid", recent())], allow_mass_delete=True)
    row_id = follower.rows()["p"][0]
    follower.db.execute(sql.SQL("delete from {}").format(follower.table))

    result = follower.publish(allow_mass_delete=True)

    assert result.changed == 1
    assert follower.rows()["p"][0] == row_id


def test_a_new_row_of_a_cold_parent_still_served_is_written(
    scene: Scene, follower: Scene
) -> None:
    scene.seed("served", 1, "s", recent(900))
    scene.candidates([("served", "s", recent(900))])

    follower.publish([("served", "new", recent())], allow_mass_delete=True)

    assert sorted(follower.rows()) == ["served"]


def test_reconciliation_writes_nothing_when_postgres_is_in_sync(
    scene: Scene, follower: Scene
) -> None:
    scene.publish([("hot", "h", recent()), ("cold", "c", recent(900))])
    first = follower.publish(
        [("hot", "a", recent()), ("cold", "b", recent())], allow_mass_delete=True
    )
    assert first.postgres_rows == 1

    again = follower.publish(allow_mass_delete=True)

    assert (again.batch_id, again.inserted, again.changed) == (None, 0, 0)
    assert sorted(follower.rows()) == ["hot"]


def cold_rows(count: int) -> list[Row]:
    return [(f"c{index:03d}", f"label {index}", recent(900)) for index in range(count)]


def test_a_correction_of_a_cold_known_key_reaches_postgres(scene: Scene) -> None:
    rows = cold_rows(20)
    first = scene.publish(rows)
    assert (first.inserted, scene.rows()) == (20, {})

    result = scene.publish([("c000", "fixed", recent(900)), *rows[1:]])

    assert (result.changed, result.postgres_rows) == (1, 1)
    row = scene.rows()["c000"]
    assert row[:2] == (1, "fixed")
    assert row[4] is None
    assert sorted(scene.rows()) == ["c000"]
    again = scene.publish()
    assert (again.batch_id, again.postgres_rows) == (None, 0)


def test_a_deletion_of_a_cold_known_key_reaches_postgres_as_a_tombstone(
    scene: Scene,
) -> None:
    rows = cold_rows(20)
    scene.publish(rows)

    result = scene.publish(rows[1:])

    assert (result.deleted, result.postgres_rows) == (1, 1)
    row = scene.rows()["c000"]
    assert row[:2] == (1, "label 0")
    assert row[3] == row[4]
    assert sorted(scene.rows()) == ["c000"]


@pytest.mark.usefixtures("no_minimum")
def test_writing_back_more_than_five_percent_cold_rows_needs_the_flag(
    scene: Scene,
) -> None:
    rows = cold_rows(20)
    scene.publish(rows)
    edited = [("c000", "x", recent(900)), ("c001", "y", recent(900)), *rows[2:]]

    with pytest.raises(ColdRewriteError, match="write 2 cold rows") as caught:
        scene.publish(edited)

    assert "of its 20 live keys" in str(caught.value)
    assert scene.rows() == {}
    assert len(staging_batches(scene.lake, scene.spec.name, scene.root)) == 1
    result = scene.publish(allow_cold_rewrite=True)
    assert result.postgres_rows == TWO
    assert sorted(scene.rows()) == ["c000", "c001"]


def test_new_and_hot_rows_do_not_count_as_cold_rewrites(scene: Scene) -> None:
    scene.publish([("cold", "one", recent(900))])

    result = scene.publish([("cold", "one", recent()), ("brand", "new", recent(900))])

    assert (result.inserted, result.changed, result.postgres_rows) == (1, 1, 1)
    assert sorted(scene.rows()) == ["cold"]
    assert scene.rows()["cold"][0] == 1


@pytest.mark.usefixtures("no_minimum")
def test_a_correction_of_a_child_of_a_cold_parent_is_written(
    scene: Scene, follower: Scene
) -> None:
    scene.candidates([("cold", "c", recent(900))])
    first = follower.publish([("cold", "one", recent())], allow_mass_delete=True)
    assert follower.rows() == {}

    with pytest.raises(ColdRewriteError, match="write 1 cold rows"):
        follower.publish([("cold", "two", recent())], allow_mass_delete=True)
    result = follower.publish(allow_mass_delete=True, allow_cold_rewrite=True)

    assert (result.changed, result.postgres_rows) == (1, 1)
    assert follower.rows()["cold"][:2] == (first.last_row_id, "two")


@pytest.mark.usefixtures("no_minimum")
def test_an_undated_cold_rewrite_counts_when_null_is_not_hot(
    cold_nulls: Scene,
) -> None:
    cold_nulls.publish([("undated", "one", None)])

    with pytest.raises(ColdRewriteError, match="write 1 cold rows"):
        cold_nulls.publish([("undated", "two", None)])

    assert cold_nulls.rows() == {}


def test_cold_rewrites_under_the_minimum_need_no_flag(scene: Scene) -> None:
    rows = cold_rows(20)
    scene.publish(rows)
    edited = [("c000", "x", recent(900)), ("c001", "y", recent(900)), *rows[2:]]

    result = scene.publish(edited)

    assert result.postgres_rows == TWO
    assert sorted(scene.rows()) == ["c000", "c001"]


@pytest.mark.usefixtures("no_minimum")
def test_cold_deletions_are_left_to_the_mass_delete_guard(scene: Scene) -> None:
    rows = cold_rows(20)
    scene.publish(rows)

    with pytest.raises(MassDeleteError, match="delete 2 of 20"):
        scene.publish(rows[2:])
    result = scene.publish(allow_mass_delete=True)

    assert (result.deleted, result.postgres_rows) == (TWO, TWO)
    assert all(row[4] is not None for row in scene.rows().values())


def test_a_cold_parent_back_in_postgres_does_not_reconcile_its_children(
    scene: Scene, follower: Scene
) -> None:
    old = recent(900)
    scene.candidates([("p", "v1", old)])
    follower.publish([("p", "kid", recent())], allow_mass_delete=True)
    assert follower.rows() == {}
    scene.seed("p", 1, "v1", old)

    result = follower.publish(allow_mass_delete=True)

    assert (result.batch_id, result.changed) == (None, 0)
    assert follower.rows() == {}
