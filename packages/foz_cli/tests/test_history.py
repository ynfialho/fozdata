"""Tests for ``foz history``: committed publish batches on MinIO into history.

Every test publishes into its own ``gold.h<hex>`` table under a unique lake
prefix on the compose MinIO and Postgres, so tests never share rows, sequences
or batch records.
"""

import json
import uuid
from collections.abc import Iterable, Iterator, Sequence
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
from foz_cli.history import (
    HISTORY_STATE,
    HistoryError,
    HistoryExporter,
    HistoryResult,
    HistoryStores,
    HistoryTools,
    history_command,
    history_key,
)
from foz_cli.main import FozGroup
from foz_cli.publish import Publisher, Stores
from foz_cli.transform import PREFIX_VARIABLE, new_lake_id
from foz_common.clock import local_month, zone_of
from foz_common.settings import Settings
from foz_datasets.registry import DatasetRegistry, DatasetSpec
from foz_lake import LakeClient, publish_silver
from foz_lake.duckdb import connect, lake_url
from foz_lake.history import (
    ABANDONED,
    COMMITTED,
    BatchRecord,
    batch_records,
    history_keys,
    history_latest,
    staging_key,
    write_batch_record,
)
from psycopg import Connection, OperationalError, sql

FIELDS = ("item_id", "label", "event_date", "source_name", "source_record_id", "run_id")
EXIT_FAILED = 1
EXIT_USAGE = 2
TWO = 2
THREE = 3
Row = tuple[str, str, date]
CANDIDATES = (
    "copy (select item_id, label, event_date, 'fake' as source_name, "
    "item_id as source_record_id, 'r1' as run_id, "
    "md5(coalesce(label::varchar, '~') || coalesce(event_date::varchar, '~')) "
    "as row_hash "
    "from rows) to ? (format parquet)"
)
STAGED = (
    "copy (select item_id, label, event_date, 'fake' as source_name, "
    "item_id as source_record_id, 'r1' as run_id, 'h' as row_hash, "
    "1::bigint as row_id, ?::timestamptz as updated_at, "
    "null::timestamptz as deleted_at from rows) to ? (format parquet)"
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


def make_spec(name: str) -> DatasetSpec:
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
    )


def recent() -> date:
    return datetime.now(UTC).date()


@dataclass
class Scene:
    spec: DatasetSpec
    lake: LakeClient
    settings: Settings
    db: Connection[Any]
    root: str
    tmp: Path
    label_sql: str = "varchar"

    @property
    def table(self) -> sql.Identifier:
        return sql.Identifier("gold", self.spec.name)

    def candidates(self, rows: Sequence[Row], *, extra: bool = False) -> None:
        run_id = new_lake_id()
        path = self.tmp / f"candidates-{uuid.uuid4().hex[:6]}.parquet"
        con = duckdb.connect()
        con.execute(
            f"create table rows (item_id varchar, label {self.label_sql}, "
            "event_date date)"
        )
        if rows:
            con.executemany("insert into rows values (?, ?, ?)", rows)
        query = CANDIDATES.replace("as row_hash", "as row_hash, 'xv' as x")
        con.execute(query if extra else CANDIDATES, [str(path)])
        con.close()
        key = f"{self.root}gold/_runs/{run_id}/{self.spec.name}.parquet"
        self.lake.put_bytes(key, path.read_bytes())
        publish_silver(self.lake, run_id, new_lake_id, self.root)

    def publish(self, rows: Sequence[Row], *, extra: bool = False) -> str | None:
        self.candidates(rows, extra=extra)
        with connect(self.settings) as duck:
            stores = Stores(
                lake=self.lake,
                duck=duck,
                postgres=self.db,
                url=lambda key: lake_url(self.settings, key),
                root=self.root,
            )
            return Publisher(self.spec, stores).publish(allow_mass_delete=True).batch_id

    def stores(
        self, duck: duckdb.DuckDBPyConnection, timezone: str = "America/Sao_Paulo"
    ) -> HistoryStores:
        return HistoryStores(
            lake=self.lake,
            duck=duck,
            url=lambda key: lake_url(self.settings, key),
            root=self.root,
            timezone=timezone,
        )

    def export(self) -> HistoryResult:
        with connect(self.settings) as duck:
            return HistoryExporter(self.spec, self.stores(duck)).export()

    def backfill(self) -> HistoryResult:
        with connect(self.settings) as duck:
            return HistoryExporter(self.spec, self.stores(duck)).backfill(self.db)

    def through(self) -> list[datetime | None]:
        table = sql.Identifier("gold", HISTORY_STATE)
        known = self.db.execute("select to_regclass(%s)", (f"gold.{HISTORY_STATE}",))
        if known.fetchone() == (None,):
            return []
        found = self.db.execute(
            sql.SQL("select complete_through from {} where dataset = %s").format(table),
            (self.spec.name,),
        )
        return [row[0] for row in found]

    def stamp(self, item_id: str) -> datetime:
        found = self.db.execute(
            sql.SQL("select updated_at from {} where item_id = %s").format(self.table),
            (item_id,),
        ).fetchone()
        assert found is not None
        return found[0]

    def history(self) -> list[str]:
        return history_keys(self.lake, self.spec.name, self.root)

    def read(self, keys: Sequence[str], column: str = "label") -> list[tuple[Any, ...]]:
        with connect(self.settings) as duck:
            relation = history_latest(
                duck,
                [f"{self.root}{key}" for key in keys],
                ("item_id",),
                lambda key: lake_url(self.settings, key),
            )
            assert relation is not None
            return (
                relation.order("item_id")
                .select(f"item_id, {column}, row_id, deleted_at is not null as deleted")
                .fetchall()
            )

    def types(self, keys: Sequence[str]) -> dict[str, str]:
        with connect(self.settings) as duck:
            relation = history_latest(
                duck,
                [f"{self.root}{key}" for key in keys],
                ("item_id",),
                lambda key: lake_url(self.settings, key),
            )
            assert relation is not None
            return {
                name: str(kind)
                for name, kind in zip(relation.columns, relation.types, strict=True)
            }

    def put_staged(
        self,
        stamp: datetime,
        *,
        status: Literal["committed", "abandoned"] | None = COMMITTED,
        recorded: int = 1,
    ) -> str:
        batch_id = new_lake_id()
        path = self.tmp / f"{batch_id}.parquet"
        con = duckdb.connect()
        con.execute(
            "create table rows as select 'a' as item_id, 'one' as label, "
            "date '2026-12-01' as event_date"
        )
        con.execute(STAGED, [stamp, str(path)])
        con.close()
        self.lake.put_bytes(
            f"{self.root}{staging_key(self.spec.name, batch_id)}", path.read_bytes()
        )
        if status is not None:
            record = BatchRecord(batch_id, self.spec.name, status, 1, recorded)
            write_batch_record(self.lake, record, self.root)
        return batch_id

    def seed(
        self, item_id: str, row_id: int, label: str, day: date | None = None
    ) -> None:
        self.db.execute(
            sql.SQL(
                "insert into {} (item_id, label, event_date, source_name, "
                "source_record_id, run_id, row_hash, row_id, updated_at) values "
                "(%s, %s, %s, 'fake', %s, 'r0', "
                "md5(coalesce(%s::text, '~') || coalesce(%s::text, '~')), %s, now())"
            ).format(self.table),
            (item_id, label, day or recent(), item_id, label, day or recent(), row_id),
        )

    def rewrite(self, item_id: str, label: str) -> None:
        self.db.execute(
            sql.SQL(
                "update {} set label = %s, updated_at = now(), "
                "row_hash = md5(coalesce(%s::text, '~') || "
                "coalesce(event_date::text, '~')) where item_id = %s"
            ).format(self.table),
            (label, label, item_id),
        )


def create_table(
    db: Connection[Any], name: str, label_type: Literal["text", "numeric"]
) -> None:
    db.execute("create schema if not exists gold")
    db.execute(
        sql.SQL(
            "create table {} (item_id text, label {}, event_date date, "
            "source_name text, source_record_id text, run_id text, row_hash text, "
            "row_id bigint not null, updated_at timestamptz not null, "
            "deleted_at timestamptz)"
        ).format(sql.Identifier("gold", name), sql.SQL(label_type))
    )
    db.execute(
        sql.SQL("create unique index on {} (item_id)").format(
            sql.Identifier("gold", name)
        )
    )
    db.execute(
        sql.SQL("create sequence {}").format(
            sql.Identifier("gold", f"{name}_row_id_seq")
        )
    )


def drop_table(db: Connection[Any], name: str) -> None:
    if db.execute("select to_regclass(%s)", (f"gold.{HISTORY_STATE}",)).fetchone() != (
        None,
    ):
        db.execute(
            sql.SQL("delete from {} where dataset = %s").format(
                sql.Identifier("gold", HISTORY_STATE)
            ),
            (name,),
        )
    db.execute(sql.SQL("drop table if exists {}").format(sql.Identifier("gold", name)))
    db.execute(
        sql.SQL("drop sequence if exists {}").format(
            sql.Identifier("gold", f"{name}_row_id_seq")
        )
    )


def build_scene(
    request: pytest.FixtureRequest, label_type: Literal["text", "numeric"]
) -> Iterator[Scene]:
    name = f"h{uuid.uuid4().hex[:12]}"
    db = request.getfixturevalue("db")
    create_table(db, name, label_type)
    try:
        yield Scene(
            spec=make_spec(name),
            lake=request.getfixturevalue("minio"),
            settings=request.getfixturevalue("settings"),
            db=db,
            root=f"tests/history/{uuid.uuid4().hex}/",
            tmp=request.getfixturevalue("tmp_path"),
            label_sql="decimal(38,10)" if label_type == "numeric" else "varchar",
        )
    finally:
        drop_table(db, name)


@pytest.fixture
def scene(request: pytest.FixtureRequest) -> Iterator[Scene]:
    yield from build_scene(request, "text")


@pytest.fixture
def numeric(request: pytest.FixtureRequest) -> Iterator[Scene]:
    yield from build_scene(request, "numeric")


def test_the_first_export_copies_the_committed_batch(scene: Scene) -> None:
    batch_id = scene.publish([("a", "one", recent()), ("b", "two", recent())])
    assert batch_id is not None

    result = scene.export()

    assert result.exported == (batch_id,)
    assert (result.rows, result.pending, result.backfill) == (TWO, (), False)
    (key,) = scene.history()
    month = local_month(datetime.now(UTC), zone_of("America/Sao_Paulo"))
    assert key == history_key(scene.spec.name, month, batch_id)
    staged = scene.lake.get_bytes(
        f"{scene.root}{staging_key(scene.spec.name, batch_id)}"
    )
    assert scene.lake.get_bytes(f"{scene.root}{key}") == staged
    assert scene.read(scene.history()) == [
        ("a", "one", 1, False),
        ("b", "two", TWO, False),
    ]


def test_an_incremental_export_adds_only_the_new_batches(scene: Scene) -> None:
    first = scene.publish([("a", "one", recent()), ("b", "two", recent())])
    scene.export()
    before = scene.history()
    second = scene.publish([("a", "ONE", recent()), ("b", "two", recent())])
    third = scene.publish(
        [("a", "ONE", recent()), ("b", "two", recent()), ("c", "3", recent())]
    )

    result = scene.export()

    assert first is not None
    assert result.exported == (second, third)
    assert result.rows == TWO
    after = scene.history()
    assert set(before) < set(after)
    assert len(after) == THREE
    assert scene.read(after) == [
        ("a", "ONE", 1, False),
        ("b", "two", TWO, False),
        ("c", "3", THREE, False),
    ]


def test_an_export_with_nothing_new_writes_nothing(scene: Scene) -> None:
    assert scene.export().exported == ()
    assert scene.history() == []
    scene.publish([("a", "one", recent())])
    scene.export()
    before = scene.history()

    result = scene.export()
    scene.publish([("a", "one", recent())])
    again = scene.export()

    assert (result.exported, result.rows) == ((), 0)
    assert again.exported == ()
    assert scene.history() == before


def test_a_deletion_is_exported_with_deleted_at(scene: Scene) -> None:
    scene.publish([("a", "one", recent()), ("b", "two", recent())])
    scene.export()
    scene.publish([("b", "two", recent())])

    result = scene.export()

    assert result.rows == 1
    assert scene.read(scene.history()) == [
        ("a", "one", 1, True),
        ("b", "two", TWO, False),
    ]


def test_batches_without_a_committed_record_are_not_exported(scene: Scene) -> None:
    stamp = datetime(2026, 12, 15, 12, tzinfo=UTC)
    committed = scene.put_staged(stamp)
    scene.put_staged(stamp, status=ABANDONED)
    unknown = scene.put_staged(stamp, status=None)

    result = scene.export()

    assert result.exported == (committed,)
    assert result.pending == (unknown,)
    (key,) = scene.history()
    assert key == history_key(scene.spec.name, "2026-12", committed)


def test_batch_month_follows_the_configured_timezone(scene: Scene) -> None:
    stamp = datetime(2026, 12, 1, 1, tzinfo=UTC)
    batch_id = scene.put_staged(stamp)

    with connect(scene.settings) as duck:
        sao_paulo = HistoryExporter(scene.spec, scene.stores(duck)).export()

    assert sao_paulo.exported == (batch_id,)
    assert scene.history() == [history_key(scene.spec.name, "2026-11", batch_id)]


def test_a_batch_whose_rows_differ_from_its_record_is_refused(scene: Scene) -> None:
    scene.put_staged(datetime(2026, 12, 15, tzinfo=UTC), recorded=TWO)

    with pytest.raises(HistoryError, match="holds 1 rows but its record says 2"):
        scene.export()

    assert scene.history() == []


def test_backfill_writes_the_whole_table_as_one_file(scene: Scene) -> None:
    scene.candidates([])
    scene.seed("a", 1, "one")
    scene.seed("b", TWO, "two")
    scene.db.execute(
        sql.SQL("update {} set deleted_at = now() where item_id = 'b'").format(
            scene.table
        )
    )

    result = scene.backfill()

    assert result.backfill
    assert result.rows == TWO
    (batch_id,) = result.exported
    (key,) = scene.history()
    assert key.endswith(f"/{batch_id}.parquet")
    assert scene.read([key]) == [("a", "one", 1, False), ("b", "two", TWO, True)]
    assert batch_records(scene.lake, scene.spec.name, scene.root) == []


def test_backfill_writes_only_versions_missing_from_the_lake(scene: Scene) -> None:
    scene.publish([("a", "one", recent()), ("b", "two", recent())])
    scene.export()
    scene.seed("old", 50, "before the lake")

    result = scene.backfill()

    assert result.rows == 1
    (key,) = [k for k in scene.history() if k.split("/")[-1][:-8] in result.exported]
    assert scene.read([key]) == [("old", "before the lake", 50, False)]
    assert scene.read(scene.history()) == [
        ("a", "one", 1, False),
        ("b", "two", TWO, False),
        ("old", "before the lake", 50, False),
    ]


def test_a_second_backfill_with_nothing_missing_writes_nothing(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    scene.seed("old", 50, "before the lake")
    scene.backfill()
    before = scene.history()

    again = scene.backfill()
    assert scene.history() == before
    scene.publish([("a", "two", recent())])
    scene.export()
    exported = scene.history()
    after_export = scene.backfill()

    assert (again.exported, again.rows) == ((), 0)
    assert (after_export.exported, after_export.rows) == ((), 0)
    assert scene.history() == exported


def test_a_committed_batch_not_exported_yet_is_left_to_the_export(
    scene: Scene,
) -> None:
    batch_id = scene.publish([("a", "one", recent())])
    scene.seed("old", 50, "before the lake")

    result = scene.backfill()

    assert result.rows == 1
    assert scene.export().exported == (batch_id,)
    assert [row[0] for row in scene.read(scene.history())] == ["a", "old"]


def test_backfill_catches_up_rows_a_postgres_build_wrote_later(scene: Scene) -> None:
    scene.candidates([("a", "one", recent())])
    scene.seed("a", 1, "one")
    assert scene.backfill().rows == 1
    scene.rewrite("a", "ONE")

    assert scene.publish([("a", "ONE", recent())]) is None
    assert scene.export().exported == ()
    caught_up = scene.backfill()

    assert caught_up.rows == 1
    assert scene.read(scene.history()) == [("a", "ONE", 1, False)]
    assert scene.backfill().rows == 0


def test_backfill_leaves_candidate_columns_postgres_lacks_untouched(
    scene: Scene,
) -> None:
    scene.publish([("a", "one", recent())], extra=True)
    scene.export()
    scene.seed("old", 50, "before the lake")

    scene.backfill()

    assert scene.read(scene.history(), "x") == [
        ("a", "xv", 1, False),
        ("old", None, 50, False),
    ]


def test_backfill_refuses_while_a_staging_batch_has_no_record(scene: Scene) -> None:
    pending = scene.put_staged(datetime(2026, 12, 15, tzinfo=UTC), status=None)
    scene.candidates([])
    scene.seed("a", 1, "one")

    with pytest.raises(HistoryError, match=f"--resolve {pending}"):
        scene.backfill()

    assert scene.history() == []


def test_backfill_keeps_the_candidate_column_types(numeric: Scene) -> None:
    numeric.publish([("a", "1.5", recent())])
    numeric.export()
    published = numeric.types(numeric.history())
    numeric.seed("old", 50, "2.25")

    numeric.backfill()

    assert numeric.types(numeric.history()) == published
    assert published["label"] == "DECIMAL(38,10)"
    assert numeric.read(numeric.history()) == [
        ("a", Decimal("1.5000000000"), 1, False),
        ("old", Decimal("2.2500000000"), 50, False),
    ]


def test_backfill_rounds_numbers_with_more_decimals_like_duckdb(
    numeric: Scene,
) -> None:
    numeric.candidates([])
    numeric.seed("up", 1, "1.00000000005")
    numeric.seed("down", TWO, "-2.00000000004")
    numeric.seed("neg", THREE, "-3.00000000005")

    numeric.backfill()

    assert numeric.read(numeric.history()) == [
        ("down", Decimal("-2.0000000000"), TWO, False),
        ("neg", Decimal("-3.0000000001"), THREE, False),
        ("up", Decimal("1.0000000001"), 1, False),
    ]
    with connect(numeric.settings) as duck:
        cast = duck.execute(
            "select 1.00000000005::decimal(38,11)::decimal(38,10), "
            "(-3.00000000005)::decimal(38,11)::decimal(38,10)"
        ).fetchone()
    assert cast == (Decimal("1.0000000001"), Decimal("-3.0000000001"))


def test_a_backfill_before_any_export_keeps_the_candidate_types(
    numeric: Scene,
) -> None:
    numeric.candidates([])
    numeric.seed("old", 50, "2.25")

    numeric.backfill()

    assert numeric.types(numeric.history())["label"] == "DECIMAL(38,10)"


def test_backfill_needs_gold_candidates_for_the_column_types(scene: Scene) -> None:
    scene.seed("a", 1, "one")

    with pytest.raises(HistoryError, match="no published gold file"):
        scene.backfill()

    assert scene.history() == []


def test_backfill_refuses_columns_the_candidates_lack(scene: Scene) -> None:
    scene.candidates([])
    scene.db.execute(
        sql.SQL("alter table {} add column extra text").format(scene.table)
    )

    with pytest.raises(HistoryError, match=r"lack: \['extra'\]"):
        scene.backfill()

    assert scene.history() == []


def test_exports_after_a_backfill_add_the_published_batches(scene: Scene) -> None:
    scene.candidates([])
    scene.seed("a", 1, "one")
    scene.backfill()
    batch_id = scene.publish([("a", "two", recent())])

    result = scene.export()

    assert result.exported == (batch_id,)
    assert scene.read(scene.history()) == [("a", "two", 1, False)]


def test_backfill_of_an_empty_table_writes_nothing(scene: Scene) -> None:
    scene.candidates([])

    result = scene.backfill()

    assert (result.exported, result.rows) == ((), 0)
    assert scene.history() == []


def test_only_a_backfill_records_how_far_history_is_complete(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    scene.export()
    assert scene.through() == []

    result = scene.backfill()

    assert result.rows == 0
    assert scene.through() == [scene.stamp("a")]
    assert result.complete_through is not None
    assert datetime.fromisoformat(result.complete_through) == scene.stamp("a")


def test_the_watermark_covers_rows_the_backfill_wrote(scene: Scene) -> None:
    scene.candidates([])
    scene.seed("a", 1, "one")

    assert scene.backfill().rows == 1

    assert scene.through() == [scene.stamp("a")]


def test_the_watermark_advances_with_each_exported_batch(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    scene.export()
    scene.backfill()
    first = scene.stamp("a")
    scene.publish([("a", "two", recent())])
    scene.export()
    assert scene.through() == [first]

    scene.backfill()
    assert scene.through() == [scene.stamp("a")]
    assert scene.stamp("a") > first
    scene.backfill()
    assert scene.through() == [scene.stamp("a")]


def test_the_watermark_stays_below_a_batch_not_exported(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    scene.export()
    first = scene.stamp("a")
    scene.publish([("a", "one", recent()), ("b", "two", recent())])
    scene.seed("late", 50, "after the batch")
    assert scene.stamp("late") > scene.stamp("b")

    assert scene.backfill().rows == 1
    assert scene.through() == [first]

    scene.export()
    scene.backfill()
    assert scene.through() == [scene.stamp("late")]


def test_an_abandoned_batch_does_not_hold_the_watermark(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    scene.export()
    scene.put_staged(datetime(2020, 1, 1, tzinfo=UTC), status=ABANDONED)

    scene.backfill()

    assert scene.through() == [scene.stamp("a")]


@pytest.mark.parametrize("recorded", [True, False])
def test_a_batch_committed_during_the_backfill_stays_above_the_watermark(
    scene: Scene, *, recorded: bool
) -> None:
    scene.publish([("a", "one", recent())])
    scene.export()
    first = scene.stamp("a")
    stamps: list[datetime] = []

    class Interrupted(HistoryExporter):
        def _load_versions(self) -> None:
            super()._load_versions()
            scene.seed("b", TWO, "two")
            stamps.append(scene.stamp("b"))
            scene.put_staged(stamps[0], status=COMMITTED if recorded else None)

    with connect(scene.settings) as duck:
        result = Interrupted(scene.spec, scene.stores(duck)).backfill(scene.db)

    assert result.rows == 1
    assert stamps[0] > first
    assert scene.through() == [first]


def test_a_key_changed_after_the_watermark_is_missing_until_its_export(
    scene: Scene,
) -> None:
    scene.seed("k", 50, "never published")
    scene.seed("m", 60, "unchanged")
    overwritten = scene.stamp("k")
    scene.publish([("k", "changed", recent()), ("m", "unchanged", recent())])
    changed = scene.stamp("k")

    scene.backfill()

    assert scene.through() == [scene.stamp("m")]
    assert overwritten <= scene.stamp("m") < changed
    assert scene.read(scene.history()) == [("m", "unchanged", 60, False)]

    scene.export()
    scene.backfill()

    assert scene.through() == [changed]
    assert scene.read(scene.history(), "updated_at") == [
        ("k", changed, 50, False),
        ("m", scene.stamp("m"), 60, False),
    ]


def test_the_watermark_never_goes_back(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    scene.export()
    scene.backfill()
    later = scene.stamp("a") + timedelta(days=1)
    scene.db.execute(
        sql.SQL("update {} set complete_through = %s where dataset = %s").format(
            sql.Identifier("gold", HISTORY_STATE)
        ),
        (later, scene.spec.name),
    )

    result = scene.backfill()

    assert scene.through() == [later]
    assert result.complete_through is not None
    assert datetime.fromisoformat(result.complete_through) == later


def test_a_failed_backfill_leaves_the_watermark(scene: Scene) -> None:
    scene.publish([("a", "one", recent())])
    scene.export()
    scene.backfill()
    before = scene.through()
    scene.seed("late", 50, "not uploaded")

    class FullLake(LakeClient):
        def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
            del key, chunks
            msg = "upload refused"
            raise ValueError(msg)

    with connect(scene.settings) as duck:
        stores = replace(
            scene.stores(duck), lake=FullLake.from_settings(scene.settings)
        )
        with pytest.raises(ValueError, match="upload refused"):
            HistoryExporter(scene.spec, stores).backfill(scene.db)

    assert scene.through() == before


def test_an_empty_dataset_gets_a_row_without_a_watermark(scene: Scene) -> None:
    scene.candidates([])

    assert scene.backfill().complete_through is None
    assert scene.through() == [None]

    scene.publish([("a", "one", recent())])
    scene.backfill()
    assert scene.through() == [None]
    scene.export()
    scene.backfill()
    assert scene.through() == [scene.stamp("a")]


def test_backfill_needs_the_sync_columns(scene: Scene) -> None:
    scene.candidates([])
    scene.db.execute(sql.SQL("alter table {} drop column row_hash").format(scene.table))

    with pytest.raises(HistoryError, match="lacks the columns"):
        scene.backfill()


def test_backfill_needs_the_table(scene: Scene) -> None:
    missing = Scene(
        spec=make_spec("h_missing"),
        lake=scene.lake,
        settings=scene.settings,
        db=scene.db,
        root=scene.root,
        tmp=scene.tmp,
    )

    with pytest.raises(HistoryError, match="does not exist"):
        missing.backfill()


def test_a_backfill_that_cannot_reach_postgres_says_so(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = HistoryTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec]),
    )

    def unreachable() -> Connection[Any]:
        msg = "connection refused\nsecond line"
        raise OperationalError(msg)

    result = CliRunner().invoke(
        FozGroup(commands={"history": history_command(unreachable, tools)}),
        ["history", scene.spec.name, "--backfill"],
    )

    assert result.exit_code == 1
    assert result.output.strip().splitlines() == [
        "Error: cannot connect to Postgres: connection refused"
    ]


def test_the_command_exports_backfills_and_reports(
    scene: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(PREFIX_VARIABLE, scene.root)
    tools = HistoryTools(
        settings=lambda: scene.settings,
        lake=lambda _: scene.lake,
        registry=lambda: DatasetRegistry([scene.spec]),
    )
    command = history_command(connect_postgres, tools)
    runner = CliRunner()
    scene.candidates([])
    scene.seed("a", 1, "one")

    backfilled = runner.invoke(command, [scene.spec.name, "--backfill"])

    assert backfilled.exit_code == 0, backfilled.output
    document = json.loads(backfilled.output.strip().splitlines()[-1])
    assert (document["rows"], document["backfill"]) == (1, True)
    again = runner.invoke(command, [scene.spec.name, "--backfill"])
    assert again.exit_code == 0, again.output
    assert json.loads(again.output.strip().splitlines()[-1])["rows"] == 0
    exported = runner.invoke(command, [scene.spec.name])
    assert exported.exit_code == 0, exported.output
    assert json.loads(exported.output.strip().splitlines()[-1])["exported"] == []
    unknown = runner.invoke(command, ["nope"])
    assert unknown.exit_code == EXIT_USAGE
    assert "unknown dataset" in unknown.output


@pytest.fixture
def internal(request: pytest.FixtureRequest) -> Iterator[Scene]:
    for built in build_scene(request, "text"):
        built.spec = built.spec.model_copy(update={"internal": True})
        yield built


def test_the_command_exports_an_internal_dataset(
    internal: Scene, monkeypatch: pytest.MonkeyPatch
) -> None:
    batch_id = internal.publish([("a", "one", recent()), ("b", "two", recent())])
    assert batch_id is not None
    monkeypatch.setenv(PREFIX_VARIABLE, internal.root)
    registry = DatasetRegistry([internal.spec])
    assert registry.names() == []
    tools = HistoryTools(
        settings=lambda: internal.settings,
        lake=lambda _: internal.lake,
        registry=lambda: registry,
    )

    result = CliRunner().invoke(
        history_command(connect_postgres, tools), [internal.spec.name]
    )

    assert result.exit_code == 0, result.output
    document = json.loads(result.output.strip().splitlines()[-1])
    assert (document["exported"], document["rows"]) == ([batch_id], TWO)
    assert internal.history() == [
        history_key(
            internal.spec.name,
            local_month(datetime.now(UTC), zone_of("America/Sao_Paulo")),
            batch_id,
        )
    ]
