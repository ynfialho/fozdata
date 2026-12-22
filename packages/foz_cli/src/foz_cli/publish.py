"""``foz publish <dataset>``: published gold candidates to the Postgres hot window.

The lake target builds gold candidates, every column of a gold row but the
sync columns, with ``row_hash``. Publishing turns them into changes:

1. Known versions are the latest version of each key in the lake (history
   files and committed staging batches, see ``foz_lake.history``) and the
   rows of the Postgres gold table; per key the highest ``updated_at`` wins,
   Postgres on a tie. Their ``row_id`` is reused.
2. One DuckDB diff makes the batch: new keys, keys whose ``row_hash`` changed
   or that come back after a deletion, and deletions (known live keys absent
   from the candidates, with their last content). Every row of the batch has
   ``updated_at`` set to one stamp, the ``now()`` of the Postgres transaction.
   New keys get row_ids above the counter, which starts at the highest of the
   last batch record, the Postgres row_id sequence and every known row_id, so
   no existing id changes and none is reused.
   Once the Postgres table lock is held the batch records and staging files
   are read again; a batch another publish wrote meanwhile aborts the run.
   Candidates with a null key column abort, and so does a batch row whose
   key Postgres holds under another row_id: row_ids are never rewritten.
3. Deleting more than 5% of the live keys aborts unless allowed.
4. The batch is written to ``staging/<dataset>/<batch_id>.parquet``. In the
   same Postgres transaction, the batch rows inside the hot window, or whose
   key is already in Postgres, are upserted where ``row_hash`` or
   ``deleted_at`` differ. A dataset the registry says is ``pruned_with`` a
   parent has no window of its own: a batch row is written when its parent is
   not cold in the release being published, or its parent key is a live row
   of the parent's Postgres table, or its key is already in Postgres. A parent
   is cold when its row in the parent's gold file is outside the parent's hot
   window by the parent's own rules, or when the parent's latest lake version
   is deleted and the gold file no longer holds it. A parent that is hot, or
   not in the lake yet, lets its rows through, so the publish order of the two
   datasets does not matter. A row skipped for a cold parent is in the lake as
   published, so the batch also reconciles: every live child candidate whose
   lake version is unchanged, whose key is missing from Postgres and whose
   parent key is live in the parent's Postgres table joins the batch with a new
   ``updated_at`` and its own ``row_id``. That repairs children skipped while
   the parent was cold, children pruned before the parent came back, and a
   parent that returned to the window. It is one anti-join over the child
   candidates, already read, plus one read of the parent's live keys; it
   writes nothing once Postgres is in sync. A cold batch row whose key is
   already known, in the lake or in Postgres, is written too: it is the
   correction or the deletion (a tombstone, with ``deleted_at``) of a row a
   sync client may hold since before ``foz prune`` removed it, and it reaches
   clients through the same ``(updated_at, row_id)`` cursor. A live one leaves
   Postgres again at the next prune, once ``foz history`` has exported the
   batch; a tombstone stays. Known means any version the lake holds, which can be
   a key first published already cold that Postgres never served, so a
   client may get a correction or a tombstone of a row it never held. That is
   accepted: neither history nor Postgres records which keys were served
   without a table that grows by one row per pruned key, such source changes
   of old rows are rare, a client upserts or ignores an id it does not hold,
   and moving old tombstones out of Postgres is left to FOZ-76. Writing back
   more live cold rows than 5% of the live keys and more than 1,000 rows
   aborts unless allowed, so a change that rewrites every version, such as a
   new column, does not refill the hot store unnoticed; deletions are left
   to the mass-delete guard. Reconciliation skips children of a parent that is
   cold in the release, so a cold parent written back does not bring its
   unchanged children with it. The row_id
   sequence is raised to the counter so the Postgres-target gold build never
   hands out a published id. The batch id, its base and counter go to the
   ``_foz_publish_batches`` log of the dataset's schema in that transaction
   too, so a batch with only cold rows still leaves proof that it committed.
   The hot window is measured from the stamp's date in the configured
   timezone.
5. After the commit the batch record marks it committed. When the transaction
   fails before the commit, the record marks it abandoned. A staging file left
   without a record (a crash, or a failed commit) blocks the next publish
   until ``--resolve``, under the same table lock, looks the batch up in the
   log and records the outcome.

A run with nothing to change writes nothing, so replaying the same candidates
is a no-op.

Internal registry datasets, hidden from every public listing, are published
here too, as full tables: the registry gives them no hot window, so every
batch row reaches Postgres.
"""

import json
import os
import tempfile
from collections.abc import Callable, Iterator, Sequence
from dataclasses import asdict, dataclass, replace
from datetime import datetime, tzinfo
from pathlib import Path
from string import Template
from typing import IO, Any, Protocol

import click
import duckdb
import pyarrow as pa
from botocore.exceptions import BotoCoreError, ClientError
from foz_common.clock import zone_of
from foz_common.errors import FozError
from foz_common.logging import get_logger
from foz_common.settings import Settings
from foz_datasets.registry import DatasetRegistry, DatasetSpec, load_registry
from foz_lake import KeyExistsError, KeyNotFoundError, LakeClient, gold_key
from foz_lake.duckdb import connect as duckdb_connect
from foz_lake.duckdb import lake_url
from foz_lake.history import (
    ABANDONED,
    COMMITTED,
    BatchRecord,
    BatchStore,
    Status,
    batch_records,
    history_keys,
    history_latest,
    staging_batches,
    staging_key,
    uncommitted_batches,
    write_batch_record,
)
from psycopg import Connection, Error, sql

from foz_cli.transform import PREFIX_VARIABLE, lake_prefix, new_lake_id

MASS_DELETE_SHARE = 0.05
COLD_REWRITE_SHARE = 0.05
COLD_REWRITE_MINIMUM = 1000
FETCH_ROWS = 10_000
CHUNK_BYTES = 8 * 1024 * 1024
ROW_HASH = "row_hash"
ROW_ID = "row_id"
UPDATED_AT = "updated_at"
DELETED_AT = "deleted_at"
SYNC_COLUMNS = (ROW_ID, UPDATED_AT, DELETED_AT)
INCOMING = "foz_publish_incoming"
STAGED_ROWS = "foz_publish_rows"
LAKE_LATEST = "foz_publish_lake_latest"
PARENT_LATEST = "foz_publish_parent_latest"
COLD_PARENTS = "cold_parents"
BATCH_LOG = "_foz_publish_batches"
DEFAULT_TIMEZONE: str = Settings.model_fields["timezone"].default

logger = get_logger(__name__)


class PublishError(FozError):
    """Raised when a dataset cannot be published; the message says why."""


class UncommittedBatchError(PublishError):
    """Raised when a staging batch of the dataset has no record yet."""


class MassDeleteError(PublishError):
    """Raised when a batch would delete more of the live keys than allowed."""


class ConcurrentPublishError(PublishError):
    """Raised when another publish of the dataset ran while this one waited."""


class ColdRewriteError(PublishError):
    """Raised when a batch would write back more cold rows than allowed."""


class RowIdMismatchError(PublishError):
    """Raised when the lake and Postgres hold one key under different row_ids."""


class PublishLake(Protocol):
    """The lake operations publishing needs."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at a new key."""
        ...

    def put_stream(self, key: str, chunks: Iterator[bytes]) -> None:
        """Write the chunks at a new key."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, or raise KeyNotFoundError."""
        ...

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under prefix, in lexicographic order."""
        ...


@dataclass(frozen=True)
class PublishResult:
    """What one publish changed."""

    dataset: str
    batch_id: str | None
    inserted: int
    changed: int
    deleted: int
    postgres_rows: int
    last_row_id: int

    def log_record(self) -> dict[str, Any]:
        """Return the result as a JSON-ready dict."""
        return asdict(self)


@dataclass(frozen=True)
class Stores:
    """Where a publish reads and writes.

    ``url`` turns a lake key into the URL DuckDB opens; ``root`` is the key
    prefix the lake objects live under ("" in production).
    """

    lake: PublishLake
    duck: duckdb.DuckDBPyConnection
    postgres: Connection[Any]
    url: Callable[[str], str]
    new_id: Callable[[], str] = new_lake_id
    root: str = ""
    timezone: str = DEFAULT_TIMEZONE


def _ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _sql(template: str, **parts: str) -> str:
    return Template(template).substitute(parts)


def _match(left: str, right: str, columns: Sequence[str]) -> str:
    return " and ".join(
        f"{left}.{_ident(column)} = {right}.{_ident(column)}" for column in columns
    )


def _chunks(stream: IO[bytes]) -> Iterator[bytes]:
    while chunk := stream.read(CHUNK_BYTES):
        yield chunk


def hot_condition(spec: DatasetSpec, at: datetime, zone: tzinfo, alias: str) -> str:
    """Return the DuckDB condition that a batch row is in the hot window at ``at``."""
    window = spec.hot_window
    if window is None:
        return "true"
    column = f"{alias}.{_ident(window.column)}"
    start = window.window_start(at, zone).isoformat()
    condition = f"{column} >= date {_literal(start)}"
    if window.null_is_hot:
        condition = f"({condition} or {column} is null)"
    return condition


class ParentLake(Protocol):
    """What reading the cold parents of a dataset needs from the stores."""

    @property
    def lake(self) -> BatchStore:
        """Return the lake the parent's files are read from."""
        ...

    @property
    def duck(self) -> duckdb.DuckDBPyConnection:
        """Return the DuckDB connection."""
        ...

    @property
    def url(self) -> Callable[[str], str]:
        """Return the function that turns a lake key into a DuckDB URL."""
        ...

    @property
    def root(self) -> str:
        """Return the key prefix of the lake objects."""
        ...

    @property
    def timezone(self) -> str:
        """Return the configured timezone."""
        ...


def load_cold_parents(
    stores: ParentLake,
    parent: DatasetSpec,
    stamp: datetime,
    like: str,
    table: str = COLD_PARENTS,
) -> None:
    """Fill the DuckDB table ``table`` with the keys of the cold parents.

    A parent is cold when its row in its current gold file is outside its hot
    window, or when its latest lake version (history files and committed
    staging batches) is deleted and the gold file no longer holds it. A key of
    a parent that is hot, or unknown to the lake, is not listed. ``like`` is
    a DuckDB relation whose key columns give the table its types.
    """
    duck = stores.duck
    names = ", ".join(_ident(c) for c in parent.primary_key)
    duck.execute(
        _sql(
            "create or replace temp table $table as select $names from $like limit 0",
            table=table,
            names=names,
            like=like,
        )
    )
    gold_url: str | None = None
    try:
        gold_url = stores.url(gold_key(stores.lake, parent.name, stores.root))
    except KeyNotFoundError:
        gold_url = None
    if gold_url is not None:
        duck.execute(
            _sql(
                "create or replace temp table parent_gold as "
                "select * from read_parquet($url)",
                url=_literal(gold_url),
            )
        )
        hot = hot_condition(parent, stamp, zone_of(stores.timezone), "p")
        duck.execute(
            _sql(
                "insert into $table select $names from parent_gold p "
                "where not coalesce($hot, false)",
                table=table,
                names=names,
                hot=hot,
            )
        )
    records = batch_records(stores.lake, parent.name, stores.root)
    keys = history_keys(stores.lake, parent.name, stores.root)
    keys += [
        staging_key(parent.name, record.batch_id)
        for record in records
        if record.status == COMMITTED
    ]
    relation = history_latest(
        duck,
        [f"{stores.root}{key}" for key in keys],
        list(parent.primary_key),
        stores.url,
    )
    if relation is None:
        return
    relation.create_view(PARENT_LATEST, replace=True)
    absent = (
        _sql(
            "and not exists (select 1 from parent_gold g where $match)",
            match=_match("g", "v", parent.primary_key),
        )
        if gold_url is not None
        else ""
    )
    duck.execute(
        _sql(
            "insert into $table select $names from $view v "
            "where v.deleted_at is not null $absent",
            table=table,
            names=names,
            view=PARENT_LATEST,
            absent=absent,
        )
    )


class Publisher:
    """Publishes one dataset's candidates; see the module docstring."""

    def __init__(
        self, spec: DatasetSpec, stores: Stores, parent: DatasetSpec | None = None
    ) -> None:
        """Publish ``spec`` through ``stores``; ``parent`` is its pruned_with."""
        self.spec = spec
        self.parent = parent
        self.stores = stores
        self.key = list(spec.primary_key)
        self.table = sql.Identifier(spec.schema_name, spec.table_name)
        self.sequence = sql.Identifier(
            spec.schema_name, f"{spec.table_name}_{ROW_ID}_seq"
        )
        self.batch_log = sql.Identifier(spec.schema_name, BATCH_LOG)

    @property
    def duck(self) -> duckdb.DuckDBPyConnection:
        """Return the DuckDB connection."""
        return self.stores.duck

    @property
    def postgres(self) -> Connection[Any]:
        """Return the Postgres connection."""
        return self.stores.postgres

    def _records(self) -> list[BatchRecord]:
        stores = self.stores
        records = batch_records(stores.lake, self.spec.name, stores.root)
        pending = uncommitted_batches(stores.lake, self.spec.name, records, stores.root)
        if pending:
            msg = (
                f"staging batches {', '.join(pending)} of {self.spec.name} have no "
                "record yet: a publish may still be running, so wait and retry. "
                "If no publish is running, the one that wrote them stopped before "
                "it knew whether Postgres committed; run `foz publish "
                f"{self.spec.name} --resolve {pending[0]}` to record the outcome. "
                "Staging files are never deleted."
            )
            raise UncommittedBatchError(msg)
        return records

    def _confirm(self, records: Sequence[BatchRecord]) -> None:
        stores = self.stores
        fresh = batch_records(stores.lake, self.spec.name, stores.root)
        staged = staging_batches(stores.lake, self.spec.name, stores.root)
        known = {record.batch_id for record in records}
        if fresh != list(records) or not known.issuperset(staged):
            msg = (
                f"another publish of {self.spec.name} wrote a batch while this one "
                "waited for the table lock; rerun `foz publish "
                f"{self.spec.name}` so it diffs against that batch"
            )
            raise ConcurrentPublishError(msg)

    def _scalar(self, query: str, params: Sequence[Any] = ()) -> Any:
        row = self.duck.execute(query, list(params)).fetchone()
        return None if row is None else row[0]

    def _columns(self, relation: str) -> list[str]:
        return [
            str(row[0])
            for row in self.duck.execute(
                _sql("describe $name", name=relation)
            ).fetchall()
        ]

    def _load_candidates(self) -> list[str]:
        stores = self.stores
        try:
            key = gold_key(stores.lake, self.spec.name, stores.root)
        except KeyNotFoundError as error:
            msg = (
                f"{error}; run `foz transform --target lake` to publish "
                "gold candidates first"
            )
            raise PublishError(msg) from error
        self.duck.execute(
            _sql(
                "create or replace temp table candidates as "
                "select * from read_parquet($url)",
                url=_literal(stores.url(key)),
            )
        )
        columns = self._columns("candidates")
        missing = [c for c in [*self.key, ROW_HASH] if c not in columns]
        reserved = [c for c in SYNC_COLUMNS if c in columns]
        if missing or reserved:
            msg = (
                f"gold candidates of {self.spec.name} lack {missing} "
                f"or carry the sync columns {reserved}"
            )
            raise PublishError(msg)
        repeated = self._scalar(
            _sql(
                "select count(*) from (select 1 from candidates group by $key "
                "having count(*) > 1)",
                key=self._duck_key(),
            )
        )
        if repeated:
            msg = f"gold candidates of {self.spec.name} repeat {repeated} key(s)"
            raise PublishError(msg)
        nulls = self._scalar(
            _sql(
                "select count(*) from candidates where $null",
                null=" or ".join(f"{_ident(c)} is null" for c in self.key),
            )
        )
        if nulls:
            msg = (
                f"gold candidates of {self.spec.name} have {nulls} row(s) with a null "
                f"primary key column of {self.key}"
            )
            raise PublishError(msg)
        return columns

    def _postgres_columns(self, candidates: Sequence[str]) -> list[str]:
        rows = self.postgres.execute(
            "select column_name from information_schema.columns "
            "where table_schema = %s and table_name = %s order by ordinal_position",
            (self.spec.schema_name, self.spec.table_name),
        ).fetchall()
        columns = [str(row[0]) for row in rows]
        if not columns:
            msg = (
                f"table {self.spec.table} does not exist; build it with "
                "`foz transform` first"
            )
            raise PublishError(msg)
        unknown = [c for c in columns if c not in candidates and c not in SYNC_COLUMNS]
        lacking = [c for c in [*SYNC_COLUMNS, ROW_HASH, *self.key] if c not in columns]
        if unknown or lacking:
            msg = (
                f"table {self.spec.table} has columns the candidates lack {unknown} "
                f"or lacks {lacking}"
            )
            raise PublishError(msg)
        return columns

    def _schema(self, query: str) -> pa.Schema:
        return self.duck.sql(query).to_arrow_table().schema

    def _copy_in(self, table: str, query: sql.Composed, params: Sequence[Any]) -> None:
        names = self._schema(_sql("select * from $table", table=table)).names
        with self.postgres.cursor(name="foz_publish") as cursor:
            cursor.execute(query, list(params))
            while rows := cursor.fetchmany(FETCH_ROWS):
                columns = list(zip(*rows, strict=True))
                batch = pa.Table.from_arrays(
                    [pa.array(values) for values in columns], names=names
                )
                self.duck.register(INCOMING, batch)
                self.duck.execute(
                    _sql(
                        "insert into $table select * from $incoming",
                        table=table,
                        incoming=INCOMING,
                    )
                )
                self.duck.unregister(INCOMING)

    def _duck_key(self) -> str:
        return ", ".join(_ident(c) for c in self.key)

    def _key_list(self) -> sql.Composable:
        return sql.SQL(", ").join(sql.Identifier(c) for c in self.key)

    def _load_postgres_versions(self) -> None:
        self.duck.execute(
            _sql(
                "create or replace temp table pg_known as select $key, "
                "null::bigint as row_id, null::varchar as row_hash, "
                "null::timestamptz as updated_at, null::timestamptz as deleted_at "
                "from candidates limit 0",
                key=self._duck_key(),
            )
        )
        query = sql.SQL(
            "select {key}, row_id, row_hash, updated_at, deleted_at from {table}"
        ).format(key=self._key_list(), table=self.table)
        self._copy_in("pg_known", query, ())

    def _load_lake_versions(self, records: Sequence[BatchRecord]) -> list[str]:
        stores = self.stores
        keys = history_keys(stores.lake, self.spec.name, stores.root)
        keys += [
            staging_key(self.spec.name, record.batch_id)
            for record in records
            if record.status == COMMITTED
        ]
        relation = history_latest(
            self.duck,
            [f"{stores.root}{key}" for key in keys],
            self.key,
            stores.url,
        )
        if relation is None:
            self.duck.execute(
                "create or replace temp table lake_known as select *, "
                "null::bigint as row_id, null::timestamptz as updated_at, "
                "null::timestamptz as deleted_at, null::varchar as batch_id "
                "from candidates limit 0"
            )
        else:
            relation.create_view(LAKE_LATEST, replace=True)
            self.duck.execute(
                _sql(
                    "create or replace temp table lake_known as select * from $view",
                    view=LAKE_LATEST,
                )
            )
        return self._columns("lake_known")

    def _known(self) -> None:
        self.duck.execute(
            _sql(
                """
                create or replace temp table known as
                select * exclude (rank) from (
                    select $key, row_id, row_hash, updated_at, deleted_at,
                        'postgres' as origin, '' as batch_id, 1 as rank
                    from pg_known
                    union all
                    select $key, row_id, row_hash, updated_at, deleted_at,
                        'lake' as origin, batch_id, 0 as rank
                    from lake_known
                )
                qualify row_number() over (
                    partition by $key
                    order by updated_at desc, rank desc, batch_id desc
                ) = 1
                """,
                key=self._duck_key(),
            )
        )

    def _gone(self, alias: str) -> str:
        return _sql(
            "$alias.deleted_at is null and not exists "
            "(select 1 from candidates c where $match)",
            alias=alias,
            match=_match("c", alias, self.key),
        )

    def _guard(self, *, allow_mass_delete: bool) -> None:
        row = self.duck.execute(
            _sql(
                "select count(*) filter (where deleted_at is null), "
                "count(*) filter (where $gone) from known k",
                gone=self._gone("k"),
            )
        ).fetchone()
        live, gone = (0, 0) if row is None else (int(row[0]), int(row[1]))
        if gone > live * MASS_DELETE_SHARE and not allow_mass_delete:
            msg = (
                f"publish would delete {gone} of {live} live keys of "
                f"{self.spec.name}, more than {MASS_DELETE_SHARE:.0%}; rerun with "
                "--allow-mass-delete if that is right"
            )
            raise MassDeleteError(msg)

    def _sequence_value(self) -> int:
        self.postgres.execute(
            sql.SQL("create sequence if not exists {}").format(self.sequence)
        )
        row = self.postgres.execute(
            sql.SQL("select last_value, is_called from {}").format(self.sequence)
        ).fetchone()
        if row is None:
            return 0
        last_value, is_called = int(row[0]), bool(row[1])
        return last_value if is_called else last_value - 1

    def _counter(self, records: Sequence[BatchRecord]) -> int:
        known = int(self._scalar("select coalesce(max(row_id), 0) from known"))
        recorded = max((record.last_row_id for record in records), default=0)
        return max(known, recorded, self._sequence_value())

    def _build_batch(
        self,
        stamp: datetime,
        top: int,
        candidates: Sequence[str],
        lake: Sequence[str],
        postgres: Sequence[str],
    ) -> tuple[int, int, int]:
        self.duck.execute(
            _sql(
                "create or replace temp table batch as "
                "select c.*, k.row_id, ?::timestamptz as updated_at, "
                "null::timestamptz as deleted_at "
                "from candidates c join known k on $match where "
                "k.row_hash is distinct from c.row_hash or k.deleted_at is not null",
                match=_match("c", "k", self.key),
            ),
            [stamp],
        )
        changed = int(self._scalar("select count(*) from batch"))
        self.duck.execute(
            _sql(
                "insert into batch by name select c.*, "
                "(?::bigint + row_number() over (order by $key))::bigint as row_id, "
                "?::timestamptz as updated_at, null::timestamptz as deleted_at "
                "from candidates c where not exists "
                "(select 1 from known k where $match)",
                key=", ".join(f"c.{_ident(c)}" for c in self.key),
                match=_match("c", "k", self.key),
            ),
            [top, stamp],
        )
        inserted = int(self._scalar("select count(*) from batch")) - changed
        reconciled = self._reconcile(stamp)
        shared = [c for c in candidates if c in lake]
        self.duck.execute(
            _sql(
                "insert into batch by name select $content, k.row_id, "
                "?::timestamptz as updated_at, ?::timestamptz as deleted_at "
                "from known k join lake_known l on $match "
                "and l.batch_id = k.batch_id where k.origin = 'lake' and $gone",
                content=", ".join(f"l.{_ident(c)}" for c in shared),
                match=_match("k", "l", self.key),
                gone=self._gone("k"),
            ),
            [stamp, stamp],
        )
        self._delete_postgres_rows(stamp, [c for c in candidates if c in postgres])
        total = int(self._scalar("select count(*) from batch"))
        deleted = total - changed - inserted - reconciled
        return inserted, changed + reconciled, deleted

    def _delete_postgres_rows(self, stamp: datetime, shared: Sequence[str]) -> None:
        row_ids = [
            int(row[0])
            for row in self.duck.execute(
                _sql(
                    "select row_id from known k where k.origin = 'postgres' and $gone",
                    gone=self._gone("k"),
                )
            ).fetchall()
        ]
        if not row_ids:
            return
        self.duck.execute(
            _sql(
                "create or replace temp table pg_gone as "
                "select $columns, null::bigint as row_id from candidates limit 0",
                columns=", ".join(_ident(c) for c in shared),
            )
        )
        query = sql.SQL("select {columns}, row_id from {table} where row_id = any(%s)")
        self._copy_in(
            "pg_gone",
            query.format(
                columns=sql.SQL(", ").join(sql.Identifier(c) for c in shared),
                table=self.table,
            ),
            [row_ids],
        )
        self.duck.execute(
            "insert into batch by name select g.*, ?::timestamptz as updated_at, "
            "?::timestamptz as deleted_at from pg_gone g",
            [stamp, stamp],
        )

    def _check_row_ids(self) -> None:
        row = self.duck.execute(
            _sql(
                "select count(*), min($first) from batch b join pg_known p on $match "
                "where p.row_id is distinct from b.row_id",
                first=f"b.{_ident(self.key[0])}",
                match=_match("p", "b", self.key),
            )
        ).fetchone()
        if row is not None and row[0]:
            msg = (
                f"{row[0]} key(s) of {self.spec.name} have one row_id in Postgres and "
                f"another in the lake (first {self.key[0]} {row[1]!r}); publishing "
                "never rewrites row_ids, so repair the table or the lake first"
            )
            raise RowIdMismatchError(msg)

    def _stage(self, batch_id: str) -> None:
        stores = self.stores
        key = f"{stores.root}{staging_key(self.spec.name, batch_id)}"
        with tempfile.TemporaryDirectory(prefix="foz-publish-") as folder:
            path = Path(folder) / "batch.parquet"
            self.duck.execute(
                "copy (select * from batch order by row_id) to ? (format parquet)",
                [str(path)],
            )
            with path.open("rb") as stream:
                stores.lake.put_stream(key, _chunks(stream))

    def _load_parent_state(self, stamp: datetime) -> None:
        link = self.spec.pruned_with
        parent = self.parent
        if link is None or parent is None or parent.hot_window is None:
            msg = f"{self.spec.name} is pruned with a parent that has no hot_window"
            raise PublishError(msg)
        load_cold_parents(self.stores, parent, stamp, "candidates")
        names = ", ".join(_ident(c) for c in link.columns)
        self.duck.execute(
            _sql(
                "create or replace temp table parent_live as "
                "select $names from candidates limit 0",
                names=names,
            )
        )
        query = sql.SQL("select {columns} from {table} where {deleted} is null")
        self._copy_in(
            "parent_live",
            query.format(
                columns=sql.SQL(", ").join(sql.Identifier(c) for c in link.columns),
                table=sql.Identifier(parent.schema_name, parent.table_name),
                deleted=sql.Identifier(DELETED_AT),
            ),
            (),
        )

    def _reconcile(self, stamp: datetime) -> int:
        link = self.spec.pruned_with
        if link is None:
            return 0
        before = int(self._scalar("select count(*) from batch"))
        self.duck.execute(
            _sql(
                "insert into batch by name select c.*, k.row_id, "
                "?::timestamptz as updated_at, null::timestamptz as deleted_at "
                "from candidates c join known k on $match "
                "where k.deleted_at is null and k.row_hash = c.row_hash "
                "and not exists (select 1 from pg_known p where $pg) "
                "and exists (select 1 from parent_live q where $parent) "
                "and not exists (select 1 from cold_parents d where $cold)",
                match=_match("c", "k", self.key),
                pg=_match("p", "c", self.key),
                parent=_match("q", "c", link.columns),
                cold=_match("d", "c", link.columns),
            ),
            [stamp],
        )
        return int(self._scalar("select count(*) from batch")) - before

    def _wanted(self, stamp: datetime) -> str:
        link = self.spec.pruned_with
        if link is None:
            return hot_condition(self.spec, stamp, zone_of(self.stores.timezone), "b")
        return _sql(
            "(not exists (select 1 from cold_parents q where $cold) "
            "or exists (select 1 from parent_live l where $live))",
            cold=_match("q", "b", link.columns),
            live=_match("l", "b", link.columns),
        )

    def _known_key(self) -> str:
        return _sql(
            "exists (select 1 from known k where $match)",
            match=_match("k", "b", self.key),
        )

    def _cold_rewrites(self, stamp: datetime) -> int:
        return int(
            self._scalar(
                _sql(
                    "select count(*) from batch b where not coalesce($hot, false) "
                    "and b.deleted_at is null and $known "
                    "and not exists (select 1 from pg_known p where $match)",
                    hot=self._wanted(stamp),
                    known=self._known_key(),
                    match=_match("p", "b", self.key),
                )
            )
        )

    def _guard_cold(self, stamp: datetime, *, allow_cold_rewrite: bool) -> None:
        cold = self._cold_rewrites(stamp)
        live = int(self._scalar("select count(*) from known where deleted_at is null"))
        many = cold > live * COLD_REWRITE_SHARE and cold > COLD_REWRITE_MINIMUM
        if many and not allow_cold_rewrite:
            msg = (
                f"publish would write {cold} cold rows of {self.spec.name} back to "
                f"Postgres, more than {COLD_REWRITE_SHARE:.0%} of its {live} live "
                f"keys and more than {COLD_REWRITE_MINIMUM}; rerun with "
                "--allow-cold-rewrite if that is right"
            )
            raise ColdRewriteError(msg)

    def _upsert(self, columns: Sequence[str], stamp: datetime) -> int:
        selected = ", ".join(f"b.{_ident(c)}" for c in columns)
        rows = self.duck.execute(
            _sql(
                "select $selected from batch b where $hot or $known order by b.row_id",
                selected=selected,
                hot=self._wanted(stamp),
                known=self._known_key(),
            )
        )
        identifiers = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
        staged = sql.Identifier(STAGED_ROWS)
        self.postgres.execute(
            sql.SQL("create temp table {staged} (like {table}) on commit drop").format(
                staged=staged, table=self.table
            )
        )
        with self.postgres.cursor().copy(
            sql.SQL("copy {staged} ({columns}) from stdin").format(
                staged=staged, columns=identifiers
            )
        ) as copy:
            while chunk := rows.fetchmany(FETCH_ROWS):
                for row in chunk:
                    copy.write_row(row)
        updates = sql.SQL(", ").join(
            sql.SQL("{column} = excluded.{column}").format(column=sql.Identifier(c))
            for c in columns
            if c not in self.key and c != ROW_ID
        )
        cursor = self.postgres.execute(
            sql.SQL(
                "insert into {table} as target ({columns}) "
                "select {columns} from {staged} "
                "on conflict ({key}) do update set {updates} "
                "where target.row_hash is distinct from excluded.row_hash "
                "or target.deleted_at is distinct from excluded.deleted_at"
            ).format(
                table=self.table,
                columns=identifiers,
                staged=staged,
                key=self._key_list(),
                updates=updates,
            )
        )
        return max(cursor.rowcount, 0)

    def _ensure_batch_log(self) -> None:
        self.postgres.execute(
            sql.SQL(
                "create table if not exists {} (batch_id text primary key, "
                "dataset text not null, base text, last_row_id bigint not null, "
                "rows bigint not null, published_at timestamptz not null)"
            ).format(self.batch_log)
        )

    def _log_batch(
        self, result: PublishResult, rows: int, base: str | None, stamp: datetime
    ) -> None:
        self._ensure_batch_log()
        self.postgres.execute(
            sql.SQL(
                "insert into {} (batch_id, dataset, base, last_row_id, rows, "
                "published_at) values (%s, %s, %s, %s, %s, %s)"
            ).format(self.batch_log),
            (result.batch_id, self.spec.name, base, result.last_row_id, rows, stamp),
        )

    def _raise_sequence(self, last_row_id: int) -> None:
        if last_row_id > self._sequence_value():
            self.postgres.execute(
                sql.SQL("select setval({}::regclass, %s)").format(
                    sql.Literal(self.sequence.as_string(self.postgres))
                ),
                (last_row_id,),
            )

    def _record(
        self,
        batch_id: str,
        status: Status,
        last_row_id: int,
        rows: int,
        base: str | None,
    ) -> None:
        record = BatchRecord(
            batch_id=batch_id,
            dataset=self.spec.name,
            status=status,
            last_row_id=last_row_id,
            rows=rows,
            base=base,
        )
        write_batch_record(self.stores.lake, record, self.stores.root)

    def publish(
        self, *, allow_mass_delete: bool = False, allow_cold_rewrite: bool = False
    ) -> PublishResult:
        """Publish the dataset's candidates; see the module docstring."""
        records = self._records()
        base = records[-1].batch_id if records else None
        self.duck.execute("set timezone = 'UTC'")
        candidates = self._load_candidates()
        staged: PublishResult | None = None
        rows = 0
        finished = False
        try:
            with self.postgres.transaction():
                columns = self._postgres_columns(candidates)
                stamp = self._begin()
                self._confirm(records)
                result = self._diff(
                    records,
                    candidates,
                    columns,
                    stamp,
                    allow_mass_delete=allow_mass_delete,
                )
                self._guard_cold(stamp, allow_cold_rewrite=allow_cold_rewrite)
                if result.batch_id is not None:
                    rows = int(self._scalar("select count(*) from batch"))
                    self._stage(result.batch_id)
                    staged = result
                    result = replace(result, postgres_rows=self._upsert(columns, stamp))
                    self._raise_sequence(result.last_row_id)
                    self._log_batch(result, rows, base, stamp)
                finished = True
        except BaseException:
            if staged is not None and staged.batch_id is not None and not finished:
                self._abandon(staged.batch_id, staged.last_row_id, rows, base)
            raise
        if result.batch_id is not None:
            self._record(result.batch_id, COMMITTED, result.last_row_id, rows, base)
        return result

    def _abandon(
        self, batch_id: str, last_row_id: int, rows: int, base: str | None
    ) -> None:
        try:
            self._record(batch_id, ABANDONED, last_row_id, rows, base)
        except Exception:
            logger.exception(
                "could not record batch %s of %s as abandoned", batch_id, self.spec.name
            )

    def _begin(self) -> datetime:
        self.postgres.execute("set local timezone to 'UTC'")
        self.postgres.execute(
            sql.SQL("lock table {} in share row exclusive mode").format(self.table)
        )
        row = self.postgres.execute("select now()").fetchone()
        if row is None:
            msg = "Postgres returned no now()"
            raise PublishError(msg)
        return row[0]

    def _diff(
        self,
        records: Sequence[BatchRecord],
        candidates: Sequence[str],
        postgres: Sequence[str],
        stamp: datetime,
        *,
        allow_mass_delete: bool,
    ) -> PublishResult:
        self._load_postgres_versions()
        lake = self._load_lake_versions(records)
        self._known()
        self._guard(allow_mass_delete=allow_mass_delete)
        if self.spec.pruned_with is not None:
            self._load_parent_state(stamp)
        top = self._counter(records)
        inserted, changed, deleted = self._build_batch(
            stamp, top, candidates, lake, postgres
        )
        self._check_row_ids()
        changes = inserted + changed + deleted
        return PublishResult(
            dataset=self.spec.name,
            batch_id=self.stores.new_id() if changes else None,
            inserted=inserted,
            changed=changed,
            deleted=deleted,
            postgres_rows=0,
            last_row_id=top + inserted,
        )

    def resolve(self, batch_id: str) -> Status:
        """Record whether the uncommitted staging batch ``batch_id`` committed.

        The batch committed when the batch log in the dataset's Postgres schema,
        written inside the publish transaction, holds ``batch_id``; otherwise it
        is recorded abandoned and the next publish stages its changes again.
        The table lock is taken first, so a publish still in flight finishes
        before the log is read.
        """
        stores = self.stores
        self.duck.execute("set timezone = 'UTC'")
        url = stores.url(f"{stores.root}{staging_key(self.spec.name, batch_id)}")
        with self.postgres.transaction():
            self._begin()
            records = batch_records(stores.lake, self.spec.name, stores.root)
            pending = uncommitted_batches(
                stores.lake, self.spec.name, records, stores.root
            )
            if batch_id not in pending:
                msg = (
                    f"{batch_id} is not an uncommitted staging batch of "
                    f"{self.spec.name}"
                )
                raise PublishError(msg)
            self._ensure_batch_log()
            logged = self.postgres.execute(
                sql.SQL(
                    "select base, last_row_id, rows from {} where batch_id = %s"
                ).format(self.batch_log),
                (batch_id,),
            ).fetchone()
        if logged is not None:
            base = None if logged[0] is None else str(logged[0])
            self._record(batch_id, COMMITTED, int(logged[1]), int(logged[2]), base)
            return COMMITTED
        row = self.duck.execute(
            "select coalesce(max(row_id), 0), count(*) from read_parquet(?)", [url]
        ).fetchone()
        top, rows = (0, 0) if row is None else (int(row[0]), int(row[1]))
        last_row_id = max([top, *(record.last_row_id for record in records)])
        base = records[-1].batch_id if records else None
        self._record(batch_id, ABANDONED, last_row_id, rows, base)
        return ABANDONED


DuckFactory = Callable[[Settings], duckdb.DuckDBPyConnection]
PostgresFactory = Callable[[], Connection[Any]]
LakeFactory = Callable[[Settings], PublishLake]


def lake_client(settings: Settings) -> PublishLake:
    """Return the lake client batches are written with."""
    return LakeClient.from_settings(settings)


@dataclass(frozen=True)
class PublishTools:
    """What ``foz publish`` opens: settings, the lake, DuckDB and Postgres."""

    settings: Callable[[], Settings] = Settings.load
    lake: LakeFactory = lake_client
    duck: DuckFactory = duckdb_connect
    registry: Callable[[], DatasetRegistry] = load_registry
    new_id: Callable[[], str] = new_lake_id


def _reason(error: BaseException) -> str:
    text = str(error).strip()
    return text.splitlines()[0] if text else type(error).__name__


def publish_command(
    connection_factory: PostgresFactory, tools: PublishTools | None = None
) -> click.Command:
    """Build ``foz publish`` over a Postgres connection factory and the tools."""
    used = tools or PublishTools()

    @click.command(name="publish")
    @click.argument("dataset")
    @click.option(
        "--allow-mass-delete",
        is_flag=True,
        help=f"Publish even when more than {MASS_DELETE_SHARE:.0%} of the live "
        "keys would be deleted.",
    )
    @click.option(
        "--allow-cold-rewrite",
        is_flag=True,
        help=f"Publish even when more cold rows than {COLD_REWRITE_SHARE:.0%} of "
        f"the live keys and {COLD_REWRITE_MINIMUM} rows would be written back to "
        "Postgres.",
    )
    @click.option(
        "--resolve",
        "resolve_batch",
        metavar="BATCH_ID",
        help="Record whether an uncommitted staging batch committed, and exit.",
    )
    def publish(
        dataset: str,
        allow_mass_delete: bool,
        allow_cold_rewrite: bool,
        resolve_batch: str | None,
    ) -> None:
        """Publish DATASET's gold candidates: staging batch and Postgres hot window.

        FOZ_DBT_LAKE_PREFIX, the test-isolation knob of `foz transform`, is
        read here too.
        """
        registry = used.registry().with_internal()
        try:
            spec = registry.get(dataset)
        except KeyError as error:
            names = ", ".join(registry.names())
            msg = f"unknown dataset {dataset!r}; choose from {names}"
            raise click.UsageError(msg) from error
        settings = used.settings()
        root = lake_prefix(os.environ.get(PREFIX_VARIABLE, ""))
        with connection_factory() as postgres, used.duck(settings) as duck:
            stores = Stores(
                lake=used.lake(settings),
                duck=duck,
                postgres=postgres,
                url=lambda key: lake_url(settings, key),
                new_id=used.new_id,
                root=root,
                timezone=settings.timezone,
            )
            link = spec.pruned_with
            parent = None if link is None else registry.get(link.dataset)
            publisher = Publisher(spec, stores, parent)
            try:
                if resolve_batch is not None:
                    status = publisher.resolve(resolve_batch)
                    click.echo(f"batch {resolve_batch} of {dataset} recorded {status}")
                    return
                result = publisher.publish(
                    allow_mass_delete=allow_mass_delete,
                    allow_cold_rewrite=allow_cold_rewrite,
                )
            except (
                PublishError,
                Error,
                duckdb.Error,
                BotoCoreError,
                ClientError,
                KeyExistsError,
                ValueError,
            ) as error:
                msg = f"cannot publish {dataset}: {_reason(error)}"
                raise click.ClickException(msg) from error
        click.echo(json.dumps(result.log_record()))

    return publish
