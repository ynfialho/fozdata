"""Gold change batches on the lake: staging files, their records and history.

``foz publish <dataset>`` diffs the published gold candidates against the
latest known version of every key and writes the changes as one batch,
``staging/<dataset>/<batch_id>.parquet``: the candidate columns, ``row_hash``,
``row_id``, ``updated_at`` and ``deleted_at``. ``batch_id`` is a ULID.

A batch counts only once its record exists,
``gold/_batches/<dataset>/<batch_id>.json``. The record says whether the
batch ``committed`` (its Postgres transaction committed) or was ``abandoned``
(it did not), and carries ``last_row_id``, the highest row_id handed out so
far, which is the dataset's row_id counter. A staging file without a record
is an uncommitted batch: the run that wrote it stopped before it knew the
outcome. Nothing here is ever deleted or replaced.

History files, ``history/<dataset>/batch_month=YYYY-MM/<batch_id>.parquet``,
hold the same columns. ``history_latest`` reads them, and any other batch
files it is given, as the latest version of each key.
"""

import json
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from string import Template
from typing import Literal, Protocol

import duckdb
from foz_common.errors import FozError
from foz_common.logging import get_logger

from foz_lake import release as lake_release
from foz_lake.release import put_batch_record
from foz_lake.silver import ULID_LENGTH, is_ulid

STAGING = "staging/"
HISTORY = "history/"
BATCHES = lake_release.BATCHES
RECORD_SUFFIX = ".json"
PARQUET_SUFFIX = ".parquet"
COMMITTED = "committed"
ABANDONED = "abandoned"
STATUSES = frozenset({COMMITTED, ABANDONED})
BATCH_MONTH = re.compile(r"batch_month=\d{4}-(0[1-9]|1[0-2])")
_NAME = re.compile(r"[a-z][a-z0-9_]*")

Status = Literal["committed", "abandoned"]
logger = get_logger(__name__)
_HISTORY_LATEST = Template(
    """
    select * from (
        select
            * exclude (filename),
            regexp_extract(filename, '$pattern', 1) as batch_id
        from read_parquet(
            [$files],
            union_by_name = true,
            filename = true,
            hive_partitioning = false
        )
        $bound
    )
    qualify row_number() over (
        partition by $partition
        order by updated_at desc, batch_id desc
    ) = 1
    """
)


class CorruptBatchRecordError(FozError, ValueError):
    """Raised when a batch record exists but cannot be read."""


class BatchStore(Protocol):
    """The lake operations batch records need."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at a new key."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, or raise KeyNotFoundError."""
        ...

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under prefix, in lexicographic order."""
        ...


def _checked_dataset(dataset: str) -> str:
    if not _NAME.fullmatch(dataset):
        msg = f"dataset must be snake_case, got {dataset!r}"
        raise ValueError(msg)
    return dataset


def _checked_batch(batch_id: str) -> str:
    if not is_ulid(batch_id):
        msg = f"batch_id must be a ULID, got {batch_id!r}"
        raise ValueError(msg)
    return batch_id


def staging_prefix(dataset: str) -> str:
    """Return the key prefix of the staging batches of a dataset."""
    return f"{STAGING}{_checked_dataset(dataset)}/"


def staging_key(dataset: str, batch_id: str) -> str:
    """Return the key of the staging file of one batch."""
    return f"{staging_prefix(dataset)}{_checked_batch(batch_id)}{PARQUET_SUFFIX}"


def history_prefix(dataset: str) -> str:
    """Return the key prefix of the history files of a dataset."""
    return f"{HISTORY}{_checked_dataset(dataset)}/"


def batch_record_key(dataset: str, batch_id: str) -> str:
    """Return the key of the record of one batch."""
    return (
        f"{BATCHES}{_checked_dataset(dataset)}/{_checked_batch(batch_id)}"
        f"{RECORD_SUFFIX}"
    )


def _stem(name: str, suffix: str) -> str | None:
    stem = name.removesuffix(suffix)
    if stem == name or not is_ulid(stem):
        return None
    return stem


def staging_batches(lake: BatchStore, dataset: str, root: str = "") -> list[str]:
    """Return the batch ids of every staging file of a dataset, oldest first."""
    prefix = f"{root}{staging_prefix(dataset)}"
    found = (
        _stem(key.removeprefix(prefix), PARQUET_SUFFIX) for key in lake.list(prefix)
    )
    return sorted(batch_id for batch_id in found if batch_id is not None)


def history_keys(lake: BatchStore, dataset: str, root: str = "") -> list[str]:
    """Return the key of every history file of a dataset, without ``root``."""
    prefix = f"{root}{history_prefix(dataset)}"
    keys: list[str] = []
    for key in lake.list(prefix):
        month, _, name = key.removeprefix(prefix).partition("/")
        if BATCH_MONTH.fullmatch(month) and _stem(name, PARQUET_SUFFIX) is not None:
            keys.append(key.removeprefix(root))
    return keys


@dataclass(frozen=True)
class BatchRecord:
    """The outcome of one batch and the row_id counter after it."""

    batch_id: str
    dataset: str
    status: Status
    last_row_id: int
    rows: int
    base: str | None = None

    def to_json(self) -> bytes:
        """Return the record as JSON bytes."""
        document = {
            "batch_id": self.batch_id,
            "dataset": self.dataset,
            "base": self.base,
            "status": self.status,
            "last_row_id": self.last_row_id,
            "rows": self.rows,
        }
        return json.dumps(document, indent=2).encode()


def _record(data: bytes, dataset: str, batch_id: str) -> BatchRecord:
    document = json.loads(data)
    base = document.get("base")
    status = document["status"]
    if status not in STATUSES:
        msg = f"unknown status {status!r}"
        raise ValueError(msg)
    record = BatchRecord(
        batch_id=str(document["batch_id"]),
        dataset=str(document["dataset"]),
        status=COMMITTED if status == COMMITTED else ABANDONED,
        last_row_id=int(document["last_row_id"]),
        rows=int(document["rows"]),
        base=None if base is None else str(base),
    )
    if (
        record.batch_id != batch_id
        or record.dataset != dataset
        or not (record.base is None or is_ulid(record.base))
        or record.last_row_id < 0
    ):
        msg = "batch_id, dataset, base or last_row_id does not match the record key"
        raise ValueError(msg)
    return record


def batch_records(lake: BatchStore, dataset: str, root: str = "") -> list[BatchRecord]:
    """Return every batch record of a dataset, oldest first.

    Keys outside the record layout are skipped. A record at a batch key that
    cannot be read raises CorruptBatchRecordError: its batch may have
    committed, so neither its staging file nor its row_id counter can be
    trusted until someone repairs it.
    """
    prefix = f"{root}{BATCHES}{_checked_dataset(dataset)}/"
    records: list[BatchRecord] = []
    for key in lake.list(prefix):
        batch_id = _stem(key.removeprefix(prefix), RECORD_SUFFIX)
        if batch_id is None:
            continue
        try:
            records.append(_record(lake.get_bytes(key), dataset, batch_id))
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            msg = f"corrupt batch record {key}: {error}"
            raise CorruptBatchRecordError(msg) from error
    return sorted(records, key=_batch_id)


def _batch_id(record: BatchRecord) -> str:
    return record.batch_id


def uncommitted_batches(
    lake: BatchStore, dataset: str, records: Sequence[BatchRecord], root: str = ""
) -> list[str]:
    """Return the staging batch ids of a dataset that have no record."""
    recorded = {record.batch_id for record in records}
    return [
        batch_id
        for batch_id in staging_batches(lake, dataset, root)
        if batch_id not in recorded
    ]


def write_batch_record(lake: BatchStore, record: BatchRecord, root: str = "") -> None:
    """Write a batch record at its new key and read it back.

    Raises KeyExistsError when another record holds the key. A record written
    after ``base`` by someone else is logged: the row_id counter stays safe
    because publish also raises it to the Postgres sequence and to every known
    row_id.
    """
    key = batch_record_key(record.dataset, record.batch_id)
    put_batch_record(lake, key, record.to_json(), root)
    found = batch_records(lake, record.dataset, root)
    if record not in found:
        msg = f"batch record {root}{key} does not read back"
        raise ValueError(msg)
    floor = record.base or ""
    others = [
        other.batch_id
        for other in found
        if other.batch_id > floor and other.batch_id != record.batch_id
    ]
    if others:
        logger.warning(
            "batch %s of %s raced batches %s",
            record.batch_id,
            record.dataset,
            ", ".join(others),
        )


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def history_latest(
    con: duckdb.DuckDBPyConnection,
    keys: Sequence[str],
    primary_key: Sequence[str],
    url: Callable[[str], str],
    through: datetime | None = None,
) -> duckdb.DuckDBPyRelation | None:
    """Return the latest version of every key in the batch files ``keys``.

    With ``through``, an aware datetime, versions with a later ``updated_at`` are
    ignored: the result is the latest version of each key at that moment.

    ``keys`` are history or staging files of one dataset; ``url`` turns a key
    into the URL DuckDB reads. The latest version of a key has the highest
    ``updated_at``, then the highest ``batch_id`` (the file's ULID), which the
    relation adds as a column. Returns None when there is no file, so an empty
    history reads as no known version.
    """
    if not keys:
        return None
    if not primary_key:
        msg = "primary_key needs at least one column"
        raise ValueError(msg)
    files = ", ".join(
        "'" + url(key).replace("'", "''") + "'" for key in sorted(set(keys))
    )
    bound = ""
    if through is not None:
        stamp = through.astimezone(UTC).isoformat()
        bound = f"where updated_at <= timestamptz '{stamp}'"
    partition = ", ".join(_quoted(column) for column in primary_key)
    query = _HISTORY_LATEST.substitute(
        files=files,
        bound=bound,
        partition=partition,
        pattern=f"([0-9A-HJKMNP-TV-Z]{{{ULID_LENGTH}}})\\{PARQUET_SUFFIX}$",
    )
    return con.sql(query)
