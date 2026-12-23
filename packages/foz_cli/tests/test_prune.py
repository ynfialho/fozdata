"""Tests for ``foz prune``: cold Postgres rows go once their version is in history.

Every test works on its own ``gold.r<hex>`` table under a unique lake prefix on
the compose MinIO and Postgres, so tests never share rows, sequences or batch
records. Nothing here may point at any other database.
"""

import json
import threading
import time
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import click
import duckdb
import pytest
from click.testing import CliRunner
from fake_source.database import connect_postgres
from fake_source.lake import minio_settings
from foz_cli.history import HISTORY_STATE, HistoryExporter, HistoryStores
from foz_cli.main import FozGroup
from foz_cli.prune import (
    ChildResult,
    HistoryStateError,
    NotInHistoryError,
    PruneError,
    Pruner,
    PruneResult,
    PruneStores,
    PruneTools,
    prune_command,
)
from foz_cli.publish import Publisher, PublishResult, Stores
from foz_cli.transform import PREFIX_VARIABLE, new_lake_id
from foz_common.clock import zone_of
from foz_common.errors import ConfigurationError
from foz_common.settings import Settings
from foz_datasets.registry import DatasetRegistry, DatasetSpec, HotWindow, PrunedWith
from foz_lake import LakeClient, publish_silver
from foz_lake.duckdb import connect, lake_url
from foz_lake.history import history_keys, staging_key
from psycopg import Connection, OperationalError, sql

FIELDS = ("item_id", "label", "event_date", "source_name", "source_record_id", "run_id")
EXIT_FAILED = 1
EXIT_USAGE = 2


def under_foz(command: click.Command) -> click.Group:
    return FozGroup(commands={"prune": command})


SAO_PAULO = zone_of("America/Sao_Paulo")
THREE = 3
OLD = date(2020, 1, 1)
OLDER = date(2019, 6, 15)
CANDIDATE_COLUMNS = (
    "select item_id, label, event_date, 'fake' as source_name, "
    "item_id as source_record_id, 'r1' as run_id, "
    "md5(coalesce(label, '~') || coalesce(event_date::varchar, '~')) as row_hash"
)
CANDIDATES = f"copy ({CANDIDATE_COLUMNS} from rows) to ? (format parquet)"
Row = tuple[str, str | None, date | None]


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


def recent(days: int = 0) -> date:
    return datetime.now(UTC).date() - timedelta(days=days)


class StampedPruner(Pruner):
    """Prunes as if Postgres said it was ``stamp``."""

    def __init__(self, spec: DatasetSpec, stores: PruneStores, stamp: datetime) -> None:
        super().__init__(spec, stores)
        self.stamp = stamp

    def _stamp(self) -> Any:
        return self.stamp


class BeforeLockPruner(Pruner):
    """Runs ``hook`` just before the ``at``-th table lock."""

    def __init__(
        self, spec: DatasetSpec, stores: PruneStores, hook: Any, at: int = 1
    ) -> None:
        super().__init__(spec, stores)
        self.hook = hook
        self.at = at
        self.locks = 0

    def _lock(self) -> None:
        self.locks += 1
        if self.locks == self.at:
            self.hook()
        super()._lock()


class LockRecordingPruner(Pruner):
    """Records the table lock modes this session holds when it reads rows."""

    modes: list[str]

    def _read(self, window: HotWindow, start: date, after: int | None) -> Any:
        found = self.postgres.execute(
            "select mode from pg_locks where pid = pg_backend_pid() "
            "and relation = %s::regclass",
            (self.spec.table,),
        ).fetchall()
        self.modes = [str(row[0]) for row in found]
        return super()._read(window, start, after)


@dataclass
class Scene:
    spec: DatasetSpec
    lake: LakeClient
    settings: Settings
    db: Connection[Any]
    root: str
    tmp: Path

    @property
    def table(self) -> sql.Identifier:
        return sql.Identifier("gold", self.spec.name)

    def candidates(self, rows: Sequence[Row]) -> None:
        run_id = new_lake_id()
        path = self.tmp / f"candidates-{uuid.uuid4().hex[:6]}.parquet"
        con = duckdb.connect()
        con.execute(
            "create table rows (item_id varchar, label varchar, event_date date)"
        )
        if rows:
            con.executemany("insert into rows values (?, ?, ?)", rows)
        con.execute(CANDIDATES, [str(path)])
        con.close()
        key = f"{self.root}gold/_runs/{run_id}/{self.spec.name}.parquet"
        self.lake.put_bytes(key, path.read_bytes())
        publish_silver(self.lake, run_id, new_lake_id, self.root)

    def publish(
        self,
        rows: Sequence[Row] | None = None,
        *,
        allow_mass_delete: bool = True,
        allow_cold_rewrite: bool = True,
    ) -> PublishResult:
        if rows is not None:
            self.candidates(rows)
        with connect(self.settings) as duck:
            stores = Stores(
                lake=self.lake,
                duck=duck,
                postgres=self.db,
                url=lambda key: lake_url(self.settings, key),
                root=self.root,
            )
            return Publisher(self.spec, stores).publish(
                allow_mass_delete=allow_mass_delete,
                allow_cold_rewrite=allow_cold_rewrite,
            )

    def history_stores(self, duck: duckdb.DuckDBPyConnection) -> HistoryStores:
        return HistoryStores(
            lake=self.lake,
            duck=duck,
            url=lambda key: lake_url(self.settings, key),
            root=self.root,
        )

    def export(self) -> None:
        with connect(self.settings) as duck:
            HistoryExporter(self.spec, self.history_stores(duck)).export()

    def backfill(self) -> None:
        with connect(self.settings) as duck:
            HistoryExporter(self.spec, self.history_stores(duck)).backfill(self.db)

    def stores(
        self,
        duck: duckdb.DuckDBPyConnection,
        postgres: Connection[Any] | None = None,
        batch_size: int = 100,
    ) -> PruneStores:
        return PruneStores(
            lake=self.lake,
            duck=duck,
            postgres=postgres or self.db,
            url=lambda key: lake_url(self.settings, key),
            root=self.root,
            batch_size=batch_size,
        )

    def prune(
        self, *, dry_run: bool = False, batch_size: int = 100, stamp: str | None = None
    ) -> PruneResult:
        with connect(self.settings) as duck:
            stores = self.stores(duck, batch_size=batch_size)
            if stamp is None:
                return Pruner(self.spec, stores).prune(dry_run=dry_run)
            when = datetime.fromisoformat(stamp)
            return StampedPruner(self.spec, stores, when).prune(dry_run=dry_run)

    def seed(
        self, item_id: str, row_id: int, label: str | None, day: date | None
    ) -> None:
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

    def seed_exported(
        self, rows: Sequence[tuple[str, int, str | None, date | None]]
    ) -> None:
        for item_id, row_id, label, day in rows:
            self.seed(item_id, row_id, label, day)
        self.candidates([(item_id, label, day) for item_id, _, label, day in rows])
        self.backfill()

    def ids(self) -> list[str]:
        found = self.db.execute(
            sql.SQL("select item_id from {} order by item_id").format(self.table)
        ).fetchall()
        return [str(row[0]) for row in found]

    def row(self, item_id: str) -> tuple[Any, ...]:
        found = self.db.execute(
            sql.SQL(
                "select row_id, label, updated_at, deleted_at from {} "
                "where item_id = %s"
            ).format(self.table),
            (item_id,),
        ).fetchone()
        assert found is not None
        return tuple(found)

    def update(self, assignment: sql.SQL, item_id: str) -> None:
        self.db.execute(
            sql.SQL("update {table} set {assignment} where item_id = %s").format(
                table=self.table, assignment=assignment
            ),
            (item_id,),
        )


def create_table(db: Connection[Any], name: str) -> None:
    table = sql.Identifier("gold", name)
    db.execute("create schema if not exists gold")
    db.execute(
        sql.SQL(
            "create table {} (item_id text, label text, event_date date, "
            "source_name text, source_record_id text, run_id text, row_hash text, "
            "row_id bigint not null, updated_at timestamptz not null, "
            "deleted_at timestamptz)"
        ).format(table)
    )
    db.execute(sql.SQL("create unique index on {} (item_id)").format(table))
    db.execute(
        sql.SQL("create sequence {}").format(
            sql.Identifier("gold", f"{name}_row_id_seq")
        )
    )


def record_state(db: Connection[Any], name: str) -> None:
    table = sql.Identifier("gold", HISTORY_STATE)
    db.execute("create schema if not exists gold")
    db.execute(
        sql.SQL(
            "create table if not exists {} (dataset text primary key, "
            "complete_through timestamptz)"
        ).format(table)
    )
    db.execute(sql.SQL("insert into {} (dataset) values (%s)").format(table), (name,))


def forget_state(db: Connection[Any], name: str) -> None:
    db.execute(
        sql.SQL("delete from {} where dataset = %s").format(
            sql.Identifier("gold", HISTORY_STATE)
        ),
        (name,),
    )


def drop_table(db: Connection[Any], name: str) -> None:
    db.execute(sql.SQL("drop table if exists {}").format(sql.Identifier("gold", name)))
    db.execute(
        sql.SQL("drop sequence if exists {}").format(
            sql.Identifier("gold", f"{name}_row_id_seq")
        )
    )


def build_scene(
    request: pytest.FixtureRequest, window: HotWindow | None, *, table: bool = True
) -> Iterator[Scene]:
    name = f"r{uuid.uuid4().hex[:12]}"
    db = request.getfixturevalue("db")
    if table:
        create_table(db, name)
    record_state(db, name)
    try:
        yield Scene(
            spec=make_spec(name, window),
            lake=request.getfixturevalue("minio"),
            settings=request.getfixturevalue("settings"),
            db=db,
            root=f"tests/prune/{uuid.uuid4().hex}/",
            tmp=request.getfixturevalue("tmp_path"),
        )
    finally:
        drop_table(db, name)
        forget_state(db, name)


@pytest.fixture
def scene(request: pytest.FixtureRequest) -> Iterator[Scene]:
    window = HotWindow(column="event_date", months=12, null_is_hot=True)
    yield from build_scene(request, window)


@pytest.fixture
def cold_nulls(request: pytest.FixtureRequest) -> Iterator[Scene]:
    yield from build_scene(
        request, HotWindow(column="event_date", months=12, null_is_hot=False)
    )


@pytest.fixture
def unwindowed(request: pytest.FixtureRequest) -> Iterator[Scene]:
    yield from build_scene(request, None)


@pytest.fixture
def no_table(request: pytest.FixtureRequest) -> Iterator[Scene]:
    window = HotWindow(column="event_date", months=12, null_is_hot=False)
    yield from build_scene(request, window, table=False)


def test_rows_in_the_window_stay_and_cold_rows_in_history_go(scene: Scene) -> None:
    scene.seed_exported(
        [
            ("old", 1, "o", OLD),
            ("older", 2, "p", OLDER),
            ("new", 3, "n", recent()),
        ]
    )

    result = scene.prune()

    assert (result.cold, result.in_history, result.deleted) == (2, 2, 2)
    assert result.dry_run is False
    assert scene.ids() == ["new"]


def test_a_pruned_row_is_removed_not_marked_deleted(scene: Scene) -> None:
    scene.seed_exported([("old", 1, "o", OLD), ("tomb", 2, "t", OLD)])

    scene.prune()

    assert scene.ids() == []
    count = scene.db.execute(
        sql.SQL("select count(*) from {} where deleted_at is not null").format(
            scene.table
        )
    ).fetchone()
    assert count == (0,)


def test_the_window_start_day_is_in_and_the_day_before_is_out(scene: Scene) -> None:
    start = HotWindow(column="event_date", months=12, null_is_hot=False).window_start(
        datetime.now(UTC), SAO_PAULO
    )
    scene.seed_exported(
        [
            ("start", 1, "s", start),
            ("before", 2, "b", start - timedelta(days=1)),
        ]
    )

    scene.prune()

    assert scene.ids() == ["start"]


def test_dry_run_counts_and_deletes_nothing(scene: Scene) -> None:
    scene.seed_exported([("old", 1, "o", OLD), ("new", 2, "n", recent())])
    scene.seed("unexported", 3, "u", OLD)

    result = scene.prune(dry_run=True)

    assert result.dry_run is True
    assert (result.cold, result.in_history, result.deleted) == (2, 1, 0)
    assert scene.ids() == ["new", "old", "unexported"]


def test_a_row_only_in_postgres_aborts_with_a_pointer_to_history(
    scene: Scene,
) -> None:
    scene.seed("old", 1, "o", OLD)
    scene.candidates([("old", "o", OLD)])

    with pytest.raises(NotInHistoryError) as caught:
        scene.prune()

    text = str(caught.value)
    assert f"foz history {scene.spec.name}" in text
    assert "--backfill" in text
    assert "nothing was deleted in this batch" in text
    assert scene.ids() == ["old"]


def test_a_committed_staging_batch_is_not_history(scene: Scene) -> None:
    result = scene.publish([("old", "o", recent())])
    assert result.batch_id is not None
    assert scene.lake.get_bytes(
        f"{scene.root}{staging_key(scene.spec.name, result.batch_id)}"
    )
    assert history_keys(scene.lake, scene.spec.name, scene.root) == []

    with pytest.raises(NotInHistoryError):
        scene.prune(stamp="2030-01-01T12:00:00+00:00")

    assert scene.ids() == ["old"]


def test_an_exported_publish_batch_lets_the_row_go(scene: Scene) -> None:
    late = recent() + timedelta(days=800)
    scene.publish([("old", "o", recent()), ("fresh", "f", late - timedelta(days=5))])
    scene.export()
    stamp = (datetime.now(UTC) + timedelta(days=800)).isoformat()

    result = scene.prune(stamp=stamp)

    assert (result.cold, result.deleted) == (1, 1)
    assert scene.ids() == ["fresh"]


@pytest.mark.parametrize(
    "assignment",
    [
        sql.SQL("row_hash = 'other'"),
        sql.SQL("updated_at = updated_at + interval '1 second'"),
        sql.SQL("row_id = row_id + 100"),
        sql.SQL("label = 'x', row_hash = md5('x')"),
    ],
)
def test_any_difference_from_the_history_version_aborts(
    scene: Scene, assignment: sql.SQL
) -> None:
    scene.seed_exported([("a", 1, "one", OLD), ("b", 2, "two", OLD)])
    scene.update(assignment, "b")

    with pytest.raises(NotInHistoryError):
        scene.prune()

    assert scene.ids() == ["a", "b"]


def test_a_row_whose_latest_history_version_is_newer_aborts(scene: Scene) -> None:
    scene.seed_exported([("a", 1, "one", OLD)])
    scene.update(sql.SQL("updated_at = updated_at - interval '1 hour'"), "a")

    with pytest.raises(NotInHistoryError):
        scene.prune()

    assert scene.ids() == ["a"]


def test_a_batch_with_one_mismatch_deletes_none_of_its_rows(scene: Scene) -> None:
    scene.seed_exported([("a", 1, "one", OLD), ("b", 2, "two", OLD)])
    scene.update(sql.SQL("row_hash = 'other'"), "b")

    with pytest.raises(NotInHistoryError, match="1 of 2 cold rows"):
        scene.prune()

    assert scene.ids() == ["a", "b"]


def test_earlier_batches_stay_deleted_when_a_later_one_aborts(scene: Scene) -> None:
    scene.seed_exported(
        [("a", 1, "1", OLD), ("b", 2, "2", OLD), ("c", 3, "3", OLD), ("d", 4, "4", OLD)]
    )
    scene.update(sql.SQL("row_hash = 'other'"), "c")

    with pytest.raises(NotInHistoryError, match=r"\(2 rows were deleted before it\)"):
        scene.prune(batch_size=2)

    assert scene.ids() == ["c", "d"]


def test_rows_are_deleted_in_batches(scene: Scene) -> None:
    rows = [(f"k{n}", n, str(n), OLD) for n in range(1, 8)]
    scene.seed_exported(rows)

    result = scene.prune(batch_size=3)

    assert (result.cold, result.deleted) == (7, 7)
    assert scene.ids() == []


def test_the_window_date_is_measured_in_the_configured_timezone(
    scene: Scene,
) -> None:
    scene.seed_exported([("kept", 1, "k", date(2025, 12, 15))])
    stamp = "2027-01-01T01:00:00+00:00"

    kept = scene.prune(stamp=stamp)

    assert kept.window_start == "2025-12-01"
    assert scene.ids() == ["kept"]
    later = scene.prune(stamp="2027-01-01T04:00:00+00:00")
    assert later.window_start == "2026-01-01"
    assert scene.ids() == []


def test_null_window_rows_are_kept_when_null_is_hot(scene: Scene) -> None:
    scene.seed_exported([("undated", 1, "u", None), ("old", 2, "o", OLD)])

    scene.prune()

    assert scene.ids() == ["undated"]


def test_null_window_rows_are_cold_when_null_is_not_hot(cold_nulls: Scene) -> None:
    cold_nulls.seed_exported([("undated", 1, "u", None), ("new", 2, "n", recent())])

    cold_nulls.prune()

    assert cold_nulls.ids() == ["new"]


def test_a_dataset_without_a_hot_window_prunes_nothing(unwindowed: Scene) -> None:
    unwindowed.seed_exported([("old", 1, "o", OLD)])

    result = unwindowed.prune()

    assert (result.window_start, result.cold, result.deleted) == (None, 0, 0)
    assert unwindowed.ids() == ["old"]


def test_deleted_rows_stay_for_sync_clients(scene: Scene) -> None:
    scene.seed_exported([("gone", 1, "g", OLD), ("old", 2, "o", OLD)])
    scene.update(sql.SQL("deleted_at = now(), updated_at = now()"), "gone")

    result = scene.prune()

    assert (result.cold, result.deleted) == (1, 1)
    assert scene.ids() == ["gone"]


def test_an_empty_table_prunes_nothing(scene: Scene) -> None:
    scene.candidates([])

    result = scene.prune()

    assert (result.cold, result.deleted) == (0, 0)


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_dataset_no_backfill_vouched_for_is_refused(
    scene: Scene, *, dry_run: bool
) -> None:
    scene.publish([("old", "o", recent())])
    scene.export()
    forget_state(scene.db, scene.spec.name)

    with pytest.raises(HistoryStateError) as caught:
        scene.prune(dry_run=dry_run, stamp="2030-01-01T12:00:00+00:00")

    assert f"`foz history {scene.spec.name} --backfill`" in str(caught.value)
    assert scene.ids() == ["old"]
    scene.backfill()
    assert scene.prune(stamp="2030-01-01T12:00:00+00:00").deleted == 1


def test_a_database_without_the_state_table_is_refused(scene: Scene) -> None:
    schema = f"s{uuid.uuid4().hex[:12]}"

    class ElsewherePruner(Pruner):
        def _check_table(self) -> None:
            self.spec = self.spec.model_copy(update={"table": f"{schema}.rows"})

    with (
        connect(scene.settings) as duck,
        pytest.raises(HistoryStateError, match="no backfill has recorded"),
    ):
        ElsewherePruner(scene.spec, scene.stores(duck)).prune()


def test_an_empty_dataset_is_pruned_after_its_first_backfill(scene: Scene) -> None:
    forget_state(scene.db, scene.spec.name)
    scene.candidates([])
    scene.backfill()

    assert scene.prune().deleted == 0


def test_a_missing_table_is_refused(no_table: Scene) -> None:
    with pytest.raises(Exception, match="does not exist"):
        no_table.prune()


def test_a_table_without_the_sync_columns_is_refused(scene: Scene) -> None:
    scene.db.execute(sql.SQL("alter table {} drop column row_hash").format(scene.table))

    with pytest.raises(Exception, match="lacks the columns"):
        scene.prune()


def test_prune_takes_the_table_lock_publish_takes(scene: Scene) -> None:
    scene.seed_exported([("old", 1, "o", OLD)])
    with connect(scene.settings) as duck:
        pruner = LockRecordingPruner(scene.spec, scene.stores(duck))
        pruner.prune()

    assert "ShareRowExclusiveLock" in pruner.modes


def test_prune_waits_for_a_publish_holding_the_lock(scene: Scene) -> None:
    scene.seed_exported([("old", 1, "o", OLD)])
    outcome: list[PruneResult] = []
    with connect_postgres() as holder, connect_postgres() as worker:
        with holder.transaction():
            holder.execute(
                sql.SQL("lock table {} in share update exclusive mode").format(
                    scene.table
                )
            )

            def run() -> None:
                with connect(scene.settings) as duck:
                    pruner = Pruner(scene.spec, scene.stores(duck, worker))
                    outcome.append(pruner.prune())

            thread = threading.Thread(target=run)
            thread.start()
            time.sleep(1)
            assert thread.is_alive()
            assert scene.ids() == ["old"]
        thread.join(timeout=30)

    assert [result.deleted for result in outcome] == [1]
    assert scene.ids() == []


def test_the_version_is_checked_again_after_the_lock(scene: Scene) -> None:
    scene.seed_exported([("old", 1, "o", OLD)])

    def publish_meanwhile() -> None:
        with connect_postgres() as other:
            other.execute(
                sql.SQL(
                    "update {} set label = 'new', row_hash = md5('new'), "
                    "updated_at = now()"
                ).format(scene.table)
            )

    with connect(scene.settings) as duck, connect_postgres() as worker:
        pruner = BeforeLockPruner(
            scene.spec, scene.stores(duck, worker), publish_meanwhile
        )
        with pytest.raises(NotInHistoryError):
            pruner.prune()

    assert scene.row("old")[1] == "new"


def test_history_exported_meanwhile_is_picked_up_in_the_next_batch(
    scene: Scene,
) -> None:
    scene.seed_exported([("a", 1, "1", OLD), ("b", 2, "2", OLD)])
    scene.seed("c", 3, "3", OLD)
    scene.candidates([("a", "1", OLD), ("b", "2", OLD), ("c", "3", OLD)])

    with connect(scene.settings) as duck, connect_postgres() as worker:
        pruner = BeforeLockPruner(
            scene.spec,
            scene.stores(duck, worker, batch_size=2),
            scene.backfill,
            at=2,
        )
        result = pruner.prune()

    assert result.deleted == len(["a", "b", "c"])
    assert scene.ids() == []


def test_a_publish_after_a_prune_brings_back_only_corrections(scene: Scene) -> None:
    rows: list[Row] = [("old", "o", OLD), ("new", "n", recent())]
    scene.seed_exported([("old", 1, "o", OLD), ("new", 2, "n", recent())])
    scene.prune()
    assert scene.ids() == ["new"]

    unchanged = scene.publish(rows)
    assert (unchanged.batch_id, unchanged.postgres_rows) == (None, 0)
    assert scene.ids() == ["new"]

    changed = scene.publish([("old", "o2", OLD), ("new", "n", recent())])
    assert (changed.inserted, changed.changed, changed.postgres_rows) == (0, 1, 1)
    assert scene.ids() == ["new", "old"]
    assert scene.row("old")[:2] == (1, "o2")
    assert changed.batch_id is not None
    with connect(scene.settings) as duck:
        staged = duck.execute(
            "select item_id, row_id from read_parquet(?)",
            [
                lake_url(
                    scene.settings,
                    f"{scene.root}{staging_key(scene.spec.name, changed.batch_id)}",
                )
            ],
        ).fetchall()
    assert staged == [("old", 1)]

    added = scene.publish(
        [("old", "o2", OLD), ("new", "n", recent()), ("later", "l", recent())]
    )
    assert (added.inserted, added.last_row_id) == (1, THREE)
    assert scene.row("later")[0] == THREE
    assert scene.ids() == ["later", "new", "old"]


def test_a_tombstone_fills_a_column_added_after_the_prune_with_null(
    scene: Scene,
) -> None:
    scene.seed_exported([("old", 1, "o", OLD), ("new", 2, "n", recent())])
    scene.prune()
    scene.db.execute(
        sql.SQL("alter table {} add column extra text").format(scene.table)
    )
    run_id = new_lake_id()
    path = scene.tmp / f"extra-{uuid.uuid4().hex[:6]}.parquet"
    con = duckdb.connect()
    con.execute(
        f"copy ({CANDIDATE_COLUMNS}, 'e'::varchar as extra from "
        "(select 'new' as item_id, 'n' as label, ?::date as event_date)) "
        "to ? (format parquet)",
        [recent(), str(path)],
    )
    con.close()
    key = f"{scene.root}gold/_runs/{run_id}/{scene.spec.name}.parquet"
    scene.lake.put_bytes(key, path.read_bytes())
    publish_silver(scene.lake, run_id, new_lake_id, scene.root)

    result = scene.publish()

    assert result.deleted == 1
    found = scene.db.execute(
        sql.SQL(
            "select label, extra, deleted_at is not null from {} where item_id = 'old'"
        ).format(scene.table)
    ).fetchone()
    assert found == ("o", None, True)


def test_sync_clients_get_corrections_and_deletions_of_pruned_rows(
    scene: Scene,
) -> None:
    scene.seed_exported(
        [("old", 1, "o", OLD), ("gone", 2, "g", OLD), ("new", 3, "n", recent())]
    )
    scene.prune()
    assert scene.ids() == ["new"]
    cursor = scene.row("new")[2]

    result = scene.publish(
        [("old", "o2", OLD), ("new", "n", recent())], allow_cold_rewrite=True
    )

    assert (result.changed, result.deleted, result.postgres_rows) == (1, 1, 2)
    fixed = scene.row("old")
    gone = scene.row("gone")
    assert fixed[:2] == (1, "o2")
    assert fixed[3] is None
    assert gone[:2] == (2, "g")
    assert gone[3] == gone[2]
    assert fixed[2] == gone[2]
    assert fixed[2] > cursor
    replay = scene.publish(allow_cold_rewrite=False)
    assert (replay.batch_id, replay.postgres_rows) == (None, 0)


def test_a_correction_is_pruned_again_once_history_has_it(scene: Scene) -> None:
    scene.seed_exported(
        [("old", 1, "o", OLD), ("gone", 2, "g", OLD), ("new", 3, "n", recent())]
    )
    scene.prune()
    scene.publish([("old", "o2", OLD), ("new", "n", recent())])

    with pytest.raises(NotInHistoryError, match=f"foz history {scene.spec.name}"):
        scene.prune()
    assert scene.ids() == ["gone", "new", "old"]

    scene.export()
    result = scene.prune()

    assert (result.cold, result.deleted) == (1, 1)
    assert scene.ids() == ["gone", "new"]
    assert scene.row("gone")[3] is not None


def test_the_command_prunes_counts_and_reports(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = PruneTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec]),
    )
    command = prune_command(connect_postgres, tools)
    runner = CliRunner()
    scene.seed_exported([("old", 1, "o", OLD), ("new", 2, "n", recent())])

    dry = runner.invoke(command, [scene.spec.name, "--dry-run"])

    assert dry.exit_code == 0, dry.output
    document = json.loads(dry.output.strip().splitlines()[-1])
    assert (document["dry_run"], document["cold"], document["deleted"]) == (True, 1, 0)
    assert scene.ids() == ["new", "old"]
    real = runner.invoke(command, [scene.spec.name, "--batch-size", "1"])
    assert real.exit_code == 0, real.output
    document = json.loads(real.output.strip().splitlines()[-1])
    assert (document["dry_run"], document["deleted"]) == (False, 1)
    assert scene.ids() == ["new"]
    unknown = runner.invoke(command, ["nope"])
    assert unknown.exit_code == EXIT_USAGE
    assert "unknown dataset" in unknown.output


def test_the_command_reports_problems_in_one_line(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    registry = DatasetRegistry([scene.spec])
    runner = CliRunner()
    scene.seed("old", 1, "o", OLD)
    scene.candidates([("old", "o", OLD)])
    tools = PruneTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: registry,
    )

    unconfirmed = runner.invoke(
        under_foz(prune_command(connect_postgres, tools)), ["prune", scene.spec.name]
    )

    assert unconfirmed.exit_code == EXIT_FAILED
    assert unconfirmed.output.startswith(f"Error: cannot prune {scene.spec.name}:")
    assert "Traceback" not in unconfirmed.output
    assert len(unconfirmed.output.strip().splitlines()) == 1

    def no_credentials(_: Settings) -> LakeClient:
        msg = "FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
        raise ConfigurationError(msg)

    blind = PruneTools(
        settings=lambda: scene.settings, lake=no_credentials, registry=lambda: registry
    )
    refused = runner.invoke(
        under_foz(prune_command(connect_postgres, blind)), ["prune", scene.spec.name]
    )

    assert refused.exit_code == EXIT_FAILED
    assert refused.output.strip().splitlines() == [
        "Error: FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
    ]


def test_the_command_reports_a_missing_table_in_one_line(
    no_table: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, no_table.root)
    tools = PruneTools(
        settings=lambda: no_table.settings,
        lake=lambda _: no_table.lake,
        registry=lambda: DatasetRegistry([no_table.spec]),
    )

    result = CliRunner().invoke(
        under_foz(prune_command(connect_postgres, tools)), ["prune", no_table.spec.name]
    )

    assert result.exit_code == EXIT_FAILED
    assert "does not exist" in result.output
    assert "Traceback" not in result.output
    assert len(result.output.strip().splitlines()) == 1


def test_the_command_skips_a_dataset_without_a_hot_window(
    unwindowed: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, unwindowed.root)
    tools = PruneTools(
        settings=lambda: unwindowed.settings,
        lake=lambda _: unwindowed.lake,
        registry=lambda: DatasetRegistry([unwindowed.spec]),
    )
    unwindowed.seed_exported([("old", 1, "o", OLD)])

    result = CliRunner().invoke(
        prune_command(connect_postgres, tools), [unwindowed.spec.name]
    )

    assert result.exit_code == 0, result.output
    assert "no hot_window" in result.output
    assert unwindowed.ids() == ["old"]


def test_a_row_id_shared_by_two_rows_deletes_nothing(scene: Scene) -> None:
    scene.seed_exported([("a", 1, "1", OLD), ("b", 1, "2", OLD)])

    with pytest.raises(PruneError, match="row_id is not unique"):
        scene.prune(batch_size=1)

    assert scene.ids() == ["a", "b"]


def test_the_command_reports_an_unreachable_postgres_in_one_line(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = PruneTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec]),
    )

    def unreachable() -> Connection[Any]:
        msg = "connection refused\nsecond line"
        raise OperationalError(msg)

    result = CliRunner().invoke(
        under_foz(prune_command(unreachable, tools)), ["prune", scene.spec.name]
    )

    assert result.exit_code == EXIT_FAILED
    assert result.output.strip().splitlines() == [
        "Error: cannot connect to Postgres: connection refused"
    ]


CHILD_FIELDS = (
    "item_id",
    "child_no",
    "label",
    "source_name",
    "source_record_id",
    "run_id",
)


def make_child_spec(name: str, parent: str) -> DatasetSpec:
    return DatasetSpec(
        name=name,
        table=f"gold.{name}",
        primary_key=("item_id", "child_no"),
        fields=CHILD_FIELDS,
        min_plan="free",
        sources=("fake",),
        license="test",
        attribution="test",
        redistributable=False,
        pruned_with=PrunedWith(dataset=parent, columns=("item_id",)),
    )


def create_child_table(db: Connection[Any], name: str) -> None:
    table = sql.Identifier("gold", name)
    db.execute(
        sql.SQL(
            "create table {} (item_id text, child_no integer, label text, "
            "source_name text, source_record_id text, run_id text, row_hash text, "
            "row_id bigint not null, updated_at timestamptz not null, "
            "deleted_at timestamptz)"
        ).format(table)
    )
    db.execute(sql.SQL("create unique index on {} (item_id, child_no)").format(table))


@dataclass
class Family:
    parent: Scene
    child: DatasetSpec
    next_row_id: int = 100
    published: bool = False

    def publish_candidates(self) -> None:
        parent = self.parent
        run_id = new_lake_id()
        path = parent.tmp / f"child-{uuid.uuid4().hex[:6]}.parquet"
        con = duckdb.connect()
        con.execute(
            "copy (select 'x'::varchar as item_id, 1::integer as child_no, "
            "'c'::varchar as label, 'fake'::varchar as source_name, "
            "'x'::varchar as source_record_id, 'r1'::varchar as run_id, "
            "md5('c')::varchar as row_hash) to ? (format parquet)",
            [str(path)],
        )
        con.close()
        key = f"{parent.root}gold/_runs/{run_id}/{self.child.name}.parquet"
        parent.lake.put_bytes(key, path.read_bytes())
        publish_silver(parent.lake, run_id, new_lake_id, parent.root)
        self.published = True

    @property
    def table(self) -> sql.Identifier:
        return sql.Identifier("gold", self.child.name)

    def seed_child(
        self, item_id: str, child_no: int, label: str = "c", *, exported: bool = True
    ) -> None:
        self.next_row_id += 1
        self.parent.db.execute(
            sql.SQL(
                "insert into {} (item_id, child_no, label, source_name, "
                "source_record_id, run_id, row_hash, row_id, updated_at) values "
                "(%s, %s, %s, 'fake', %s, 'r0', md5(%s), %s, "
                "now() - interval '1 day')"
            ).format(self.table),
            (item_id, child_no, label, item_id, label, self.next_row_id),
        )
        if exported:
            self.export_child()

    def export_child(self) -> None:
        parent = self.parent
        if not self.published:
            self.publish_candidates()
        with connect(parent.settings) as duck:
            HistoryExporter(self.child, parent.history_stores(duck)).backfill(parent.db)

    def forget_parent(self, item_id: str, day: date | None, row_id: int) -> None:
        parent = self.parent
        parent.seed_exported([(item_id, row_id, "p", day)])
        parent.db.execute(
            sql.SQL("delete from {} where item_id = %s").format(parent.table),
            (item_id,),
        )

    def children(self) -> list[tuple[str, int]]:
        found = self.parent.db.execute(
            sql.SQL(
                "select item_id, child_no from {} order by item_id, child_no"
            ).format(self.table)
        ).fetchall()
        return [(str(row[0]), int(row[1])) for row in found]

    def prune(self, *, dry_run: bool = False, batch_size: int = 100) -> PruneResult:
        parent = self.parent
        with connect(parent.settings) as duck:
            stores = parent.stores(duck, batch_size=batch_size)
            return Pruner(parent.spec, stores, [self.child]).prune(dry_run=dry_run)


@pytest.fixture
def family(request: pytest.FixtureRequest) -> Iterator[Family]:
    window = HotWindow(column="event_date", months=12, null_is_hot=True)
    for parent in build_scene(request, window):
        name = f"c{uuid.uuid4().hex[:12]}"
        create_child_table(parent.db, name)
        record_state(parent.db, name)
        try:
            yield Family(parent, make_child_spec(name, parent.spec.name))
        finally:
            parent.db.execute(
                sql.SQL("drop table if exists {}").format(sql.Identifier("gold", name))
            )
            forget_state(parent.db, name)


def seed_family(family: Family) -> None:
    family.parent.seed_exported(
        [("old", 1, "o", OLD), ("older", 2, "p", OLDER), ("new", 3, "n", recent())]
    )
    for item_id in ("old", "older", "new"):
        family.seed_child(item_id, 1, exported=False)
        family.seed_child(item_id, 2, exported=False)
    family.export_child()


def test_the_children_of_a_pruned_row_leave_postgres_with_it(family: Family) -> None:
    seed_family(family)

    result = family.prune()

    assert family.parent.ids() == ["new"]
    assert family.children() == [("new", 1), ("new", 2)]
    assert (result.cold, result.in_history, result.deleted) == (2, 2, 2)
    assert [asdict(child) for child in result.children] == [
        {
            "dataset": family.child.name,
            "cold": 4,
            "in_history": 4,
            "deleted": 4,
            "orphans": 0,
            "orphans_kept": 0,
        }
    ]


def test_the_children_of_a_hot_row_stay(family: Family) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.seed_child("new", 1)

    result = family.prune()

    assert family.children() == [("new", 1)]
    assert result.children == (ChildResult(family.child.name, 0, 0, 0),)


def test_children_go_batch_by_batch_with_their_parent(family: Family) -> None:
    seed_family(family)

    result = family.prune(batch_size=1)

    assert family.parent.ids() == ["new"]
    assert family.children() == [("new", 1), ("new", 2)]
    assert result.children[0].deleted == len(("old", "older")) * 2


def test_a_child_missing_from_history_blocks_the_prune(family: Family) -> None:
    seed_family(family)
    family.seed_child("old", 3, exported=False)

    with pytest.raises(NotInHistoryError) as caught:
        family.prune()

    text = str(caught.value)
    assert f"foz history {family.child.name}" in text
    assert "--backfill" in text
    assert f"pruned with {family.parent.spec.name}" in text
    assert "nothing was deleted in this batch" in text
    assert family.parent.ids() == ["new", "old", "older"]
    assert len(family.children()) == len(("old", "older", "new")) * 2 + 1


@pytest.mark.parametrize("dry_run", [False, True])
def test_a_child_no_backfill_vouched_for_blocks_the_prune(
    family: Family, *, dry_run: bool
) -> None:
    seed_family(family)
    forget_state(family.parent.db, family.child.name)

    with pytest.raises(HistoryStateError) as caught:
        family.prune(dry_run=dry_run)

    text = str(caught.value)
    assert f"`foz history {family.child.name} --backfill`" in text
    assert f"foz history {family.parent.spec.name} " not in text
    assert family.parent.ids() == ["new", "old", "older"]


def test_a_child_changed_after_its_export_blocks_the_prune(family: Family) -> None:
    seed_family(family)
    family.parent.db.execute(
        sql.SQL(
            "update {} set updated_at = now(), label = 'changed' "
            "where item_id = 'old' and child_no = 1"
        ).format(family.table)
    )

    with pytest.raises(NotInHistoryError, match="not in history"):
        family.prune()

    assert family.parent.ids() == ["new", "old", "older"]


def test_a_child_with_no_history_at_all_blocks_the_prune(family: Family) -> None:
    family.parent.seed_exported([("old", 1, "o", OLD)])
    family.seed_child("old", 1, exported=False)

    with pytest.raises(NotInHistoryError, match="not in history"):
        family.prune()

    assert family.parent.ids() == ["old"]
    assert family.children() == [("old", 1)]


def test_a_blocked_batch_leaves_earlier_batches_deleted(family: Family) -> None:
    family.parent.seed_exported([("old", 1, "o", OLD), ("older", 2, "p", OLDER)])
    family.seed_child("old", 1)
    family.seed_child("older", 1, exported=False)

    with pytest.raises(NotInHistoryError, match="1 rows were deleted before it"):
        family.prune(batch_size=1)

    assert family.parent.ids() == ["older"]
    assert family.children() == [("older", 1)]


def test_dry_run_counts_the_children_and_deletes_nothing(family: Family) -> None:
    seed_family(family)
    family.seed_child("old", 3, exported=False)

    result = family.prune(dry_run=True)

    assert result.deleted == 0
    assert result.children == (ChildResult(family.child.name, 5, 4, 0),)
    assert family.parent.ids() == ["new", "old", "older"]
    assert len(family.children()) == len(("old", "older", "new")) * 2 + 1


def test_a_deleted_child_stays_for_sync_clients(family: Family) -> None:
    seed_family(family)
    family.parent.db.execute(
        sql.SQL(
            "update {} set deleted_at = now() where item_id = 'old' and child_no = 2"
        ).format(family.table)
    )

    result = family.prune()

    assert ("old", 2) in family.children()
    assert ("old", 1) not in family.children()
    assert result.children[0].deleted == len(("old", "older")) * 2 - 1


def test_a_child_table_without_the_sync_columns_is_refused(family: Family) -> None:
    seed_family(family)
    family.parent.db.execute(
        sql.SQL("alter table {} drop column row_hash").format(family.table)
    )

    with pytest.raises(PruneError, match="lacks the columns"):
        family.prune()

    assert family.parent.ids() == ["new", "old", "older"]


def test_a_missing_child_table_is_refused(family: Family) -> None:
    seed_family(family)
    family.parent.db.execute(sql.SQL("drop table {}").format(family.table))

    with pytest.raises(PruneError, match="build it with `foz transform` first"):
        family.prune(dry_run=True)

    assert family.parent.ids() == ["new", "old", "older"]


def test_the_command_prunes_the_children_the_registry_names(
    family: Family, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene = family.parent
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = PruneTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec, family.child]),
    )
    command = prune_command(connect_postgres, tools)
    runner = CliRunner()
    seed_family(family)

    dry = runner.invoke(command, [scene.spec.name, "--dry-run"])

    assert dry.exit_code == 0, dry.output
    document = json.loads(dry.output.strip().splitlines()[-1])
    assert document["children"] == [
        {
            "dataset": family.child.name,
            "cold": 4,
            "in_history": 4,
            "deleted": 0,
            "orphans": 0,
            "orphans_kept": 0,
        }
    ]
    real = runner.invoke(command, [scene.spec.name])
    assert real.exit_code == 0, real.output
    document = json.loads(real.output.strip().splitlines()[-1])
    assert document["children"][0]["deleted"] == len(("old", "older")) * 2
    assert family.children() == [("new", 1), ("new", 2)]


def test_the_command_reports_a_child_missing_from_history_in_one_line(
    family: Family, monkeypatch: pytest.MonkeyPatch
) -> None:
    scene = family.parent
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = PruneTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec, family.child]),
    )
    scene.seed_exported([("old", 1, "o", OLD)])
    family.seed_child("old", 1, exported=False)

    result = CliRunner().invoke(
        prune_command(connect_postgres, tools), [scene.spec.name]
    )

    assert result.exit_code == EXIT_FAILED
    assert f"foz history {family.child.name}" in result.output
    assert len(result.output.strip().splitlines()) == 1
    assert scene.ids() == ["old"]


def test_orphans_of_an_earlier_prune_are_pruned_too(family: Family) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.forget_parent("ghost", OLD, 50)
    family.seed_child("new", 1, exported=False)
    family.seed_child("ghost", 1, exported=False)
    family.seed_child("ghost", 2, exported=False)
    family.export_child()

    result = family.prune()

    assert family.children() == [("new", 1)]
    assert result.children == (ChildResult(family.child.name, 2, 2, 2, orphans=2),)
    assert result.cold == 0


def test_dry_run_counts_the_orphans_and_deletes_nothing(family: Family) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.forget_parent("ghost", OLD, 50)
    family.forget_parent("lost", OLDER, 51)
    family.parent.candidates(
        [("new", "n", recent()), ("ghost", "p", OLD), ("lost", "p", OLDER)]
    )
    family.seed_child("ghost", 1)
    family.seed_child("lost", 1, exported=False)

    result = family.prune(dry_run=True)

    assert result.children == (ChildResult(family.child.name, 2, 1, 0, orphans=2),)
    assert family.children() == [("ghost", 1), ("lost", 1)]


def test_an_orphan_missing_from_history_blocks_the_prune(family: Family) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.forget_parent("ghost", OLD, 50)
    family.forget_parent("lost", OLDER, 51)
    family.parent.candidates(
        [("new", "n", recent()), ("ghost", "p", OLD), ("lost", "p", OLDER)]
    )
    family.seed_child("ghost", 1)
    family.seed_child("lost", 1, exported=False)

    with pytest.raises(NotInHistoryError) as caught:
        family.prune()

    text = str(caught.value)
    assert f"foz history {family.child.name}" in text
    assert f"orphans of {family.parent.spec.name}" in text
    assert family.children() == [("ghost", 1), ("lost", 1)]


def test_orphans_go_in_batches(family: Family) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.forget_parent("ghost", OLD, 50)
    for number in range(1, 4):
        family.seed_child("ghost", number, exported=False)
    family.export_child()

    result = family.prune(batch_size=2)

    assert family.children() == []
    assert result.children[0].orphans == THREE


def test_the_children_of_a_parent_deleted_only_in_postgres_are_kept(
    family: Family,
) -> None:
    family.parent.seed_exported([("gone", 1, "g", recent())])
    family.seed_child("gone", 1)
    family.parent.update(sql.SQL("deleted_at = now()"), "gone")

    result = family.prune()

    assert family.children() == [("gone", 1)]
    assert result.children[0].orphans == 0
    assert result.children[0].orphans_kept == 1


def test_the_live_children_of_a_published_parent_tombstone_are_pruned(
    family: Family,
) -> None:
    family.parent.seed_exported([("gone", 1, "g", OLD), ("new", 2, "n", recent())])
    family.seed_child("gone", 1)
    family.parent.publish([("new", "n", recent())])
    family.parent.export()
    assert family.parent.row("gone")[3] is not None

    result = family.prune()

    assert family.children() == []
    assert result.children[0].orphans == 1
    assert family.parent.ids() == ["gone", "new"]


def test_orphans_of_a_hot_parent_or_one_without_history_are_kept(
    family: Family,
) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.forget_parent("warm", recent(), 50)
    family.forget_parent("undated", None, 51)
    family.seed_child("warm", 1, exported=False)
    family.seed_child("undated", 1, exported=False)
    family.seed_child("unknown", 1, exported=False)
    family.export_child()

    result = family.prune()

    assert family.children() == [("undated", 1), ("unknown", 1), ("warm", 1)]
    assert result.children == (
        ChildResult(family.child.name, 0, 0, 0, orphans=0, orphans_kept=3),
    )
    dry = family.prune(dry_run=True)
    assert dry.children[0].orphans_kept == THREE


def test_the_orphans_of_a_deleted_parent_version_are_pruned(family: Family) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.forget_parent("gone", recent(), 50)
    family.parent.candidates([("new", "n", recent())])
    family.parent.publish(allow_mass_delete=True)
    family.parent.export()
    family.parent.db.execute(
        sql.SQL("delete from {} where item_id = 'gone'").format(family.parent.table)
    )
    family.seed_child("gone", 1)

    result = family.prune()

    assert family.children() == []
    assert result.children[0].orphans == 1


def test_an_orphan_of_a_parent_hot_in_the_current_gold_is_kept(
    family: Family,
) -> None:
    family.parent.seed_exported([("new", 1, "n", recent())])
    family.forget_parent("back", OLD, 50)
    family.parent.candidates([("new", "n", recent()), ("back", "p", recent())])
    family.seed_child("back", 1)

    result = family.prune()

    assert family.children() == [("back", 1)]
    assert result.children[0].orphans == 0
    assert result.children[0].orphans_kept == 1


def publish_children(family: Family, rows: Sequence[tuple[str, int, str]]) -> None:
    parent = family.parent
    run_id = new_lake_id()
    path = parent.tmp / f"child-{uuid.uuid4().hex[:6]}.parquet"
    con = duckdb.connect()
    con.execute("create table kids (item_id varchar, child_no integer, label varchar)")
    con.executemany("insert into kids values (?, ?, ?)", rows)
    con.execute(
        "copy (select item_id, child_no, label, 'fake'::varchar as source_name, "
        "item_id as source_record_id, 'r1'::varchar as run_id, "
        "md5(label)::varchar as row_hash from kids) to ? (format parquet)",
        [str(path)],
    )
    con.close()
    key = f"{parent.root}gold/_runs/{run_id}/{family.child.name}.parquet"
    parent.lake.put_bytes(key, path.read_bytes())
    publish_silver(parent.lake, run_id, new_lake_id, parent.root)
    with connect(parent.settings) as duck:
        stores = Stores(
            lake=parent.lake,
            duck=duck,
            postgres=parent.db,
            url=lambda key: lake_url(parent.settings, key),
            root=parent.root,
        )
        Publisher(family.child, stores, parent.spec).publish(
            allow_mass_delete=True, allow_cold_rewrite=True
        )


def test_a_child_correction_of_a_pruned_parent_comes_back_and_leaves_again(
    family: Family,
) -> None:
    family.parent.seed_exported([("old", 1, "o", OLD), ("new", 2, "n", recent())])
    family.seed_child("old", 1)
    family.prune()
    assert family.children() == []

    publish_children(family, [("old", 1, "c2")])

    assert family.children() == [("old", 1)]
    with pytest.raises(NotInHistoryError, match=f"foz history {family.child.name}"):
        family.prune()
    with connect(family.parent.settings) as duck:
        HistoryExporter(family.child, family.parent.history_stores(duck)).export()
    result = family.prune()
    assert family.children() == []
    assert result.children[0].orphans == 1
