"""Silver releases: run-scoped Parquet files and append-only publication records.

A lake transform run writes every silver model under its own prefix,
``silver/_runs/<run_id>/<source>/<dataset>.parquet``, and every gold candidate
set under ``gold/_runs/<run_id>/<dataset>.parquet``, which no reader opens
until the run is published. Publishing writes one new object,
``silver/_published/<publish_id>.json``, after every model and test of the run
passed. It names the run, the release it was merged on (``base``), and maps
each silver ``<source>/<dataset>`` and each ``gold/<dataset>`` to the key of
its file, so silver and gold of one run become visible together. Datasets the
run did not build keep the file of the base release, so a run narrowed by
``--select`` does not hide the rest of silver and gold.

Nothing is replaced: like partition manifests, publication records are a series
of new keys, and the highest ``publish_id`` is the current release. A
``publish_id`` is a ULID (26 Crockford base32 characters, sorting by time);
keys under ``_published/`` with any other stem are ignored. A failed run
publishes nothing, so readers keep the last good release and never see files
from two runs of one dataset.

Consistency holds per run: a run that builds a gold dataset also rebuilds the
silver it reads (``foz transform`` adds those parents to the selection), so each
gold file sits beside the silver files it was built from, under the same run id.
Merged releases can mix runs across datasets, never within one gold file.

A run that started ``MAX_RUN_AGE_DAYS`` or more ago is never published
(``check_run_fresh``, checked again right before its first record is written), and
retention never deletes a run younger than ``MIN_GC_AGE_DAYS``, one day more,
so a run that passes the check is never collected while it publishes.

Publishes are serialized by the single pipeline job (the cron runs one
instance), and ULIDs from different hosts order only as well as their clocks.
For the rare overlap, a publisher re-reads the records after writing its own.
A record newer than its base that it neither built on nor is built on it means
a concurrent publish its merge missed, so it merges again on top of the newest
record it did not write itself and writes a new record, a bounded number of
times. Each publisher makes sure its own run reaches the newest release; the
publisher it raced does the same for its run.
"""

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol

from foz_common.errors import FozError
from foz_common.logging import get_logger

from foz_lake import release as lake_release
from foz_lake.client import KeyExistsError, KeyNotFoundError
from foz_lake.release import GOLD_RUNS, SILVER_RUNS, put_publication

GOLD = "gold"
SILVER_PUBLISHED = lake_release.SILVER_PUBLISHED
PUBLISHED_SUFFIX = ".json"
PARQUET_SUFFIX = ".parquet"
ULID_DIGITS = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
ULID_ALPHABET = frozenset(ULID_DIGITS)
ULID_LENGTH = 26
ULID_BITS = 5
ULID_TIME_LENGTH = 10
MS_PER_SECOND = 1000
PUBLISH_ATTEMPTS = 5
MAX_RUN_AGE_DAYS = 2
MAX_RUN_AGE = timedelta(days=MAX_RUN_AGE_DAYS)
MIN_GC_AGE_DAYS = MAX_RUN_AGE_DAYS + 1
SECONDS_PER_HOUR = 3600

logger = get_logger(__name__)


class PublishConflictError(FozError):
    """Raised when concurrent publishes keep racing past the retry budget."""


class StaleRunError(FozError):
    """Raised when a run is too old to publish."""


class SilverStore(Protocol):
    """The lake operations a silver release needs."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at a new key."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, or raise KeyNotFoundError."""
        ...

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under prefix, in lexicographic order."""
        ...


@dataclass(frozen=True)
class SilverRelease:
    """One published state of silver: the files readers should open."""

    publish_id: str
    run_id: str
    files: Mapping[str, str]
    base: str | None = None

    def to_json(self) -> bytes:
        """Return the publication record as JSON bytes."""
        document = {
            "publish_id": self.publish_id,
            "run_id": self.run_id,
            "base": self.base,
            "files": dict(sorted(self.files.items())),
        }
        return json.dumps(document, indent=2).encode()


def is_ulid(value: str) -> bool:
    """Return whether value is 26 upper-case Crockford base32 characters."""
    return len(value) == ULID_LENGTH and set(value) <= ULID_ALPHABET


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


def ulid_time(value: str) -> datetime:
    """Return the creation time a ULID carries in its first ten characters."""
    if not is_ulid(value):
        msg = f"not a ULID: {value!r}"
        raise ValueError(msg)
    millis = 0
    for character in value[:ULID_TIME_LENGTH]:
        millis = (millis << ULID_BITS) | ULID_DIGITS.index(character)
    return datetime.fromtimestamp(millis / MS_PER_SECOND, UTC)


def check_run_fresh(run_id: str, now: datetime) -> None:
    """Raise StaleRunError when the run started MAX_RUN_AGE or more before now.

    A run id that is not a ULID carries no start time and passes; retention
    never deletes such a run folder either.
    """
    if not is_ulid(run_id):
        return
    age = now - ulid_time(run_id)
    if age >= MAX_RUN_AGE:
        hours = age.total_seconds() / SECONDS_PER_HOUR
        msg = (
            f"run {run_id} started {hours:.1f} hours ago; a run of "
            f"{MAX_RUN_AGE_DAYS} days or more cannot be published, run the "
            "transform again"
        )
        raise StaleRunError(msg)


def ulid_after(value: str) -> str:
    """Return the ULID one above value, so ids stay increasing in one millisecond.

    Raises ValueError when value is not a ULID or is the largest one.
    """
    if not is_ulid(value):
        msg = f"not a ULID: {value!r}"
        raise ValueError(msg)
    number = 0
    for character in value:
        number = (number << ULID_BITS) | ULID_DIGITS.index(character)
    number += 1
    if number >> (ULID_BITS * ULID_LENGTH):
        msg = "no ULID above the largest one"
        raise ValueError(msg)
    mask = (1 << ULID_BITS) - 1
    return "".join(
        ULID_DIGITS[(number >> (ULID_BITS * shift)) & mask]
        for shift in reversed(range(ULID_LENGTH))
    )


def _checked_run_id(run_id: str) -> str:
    if not (run_id and run_id.isascii() and run_id.isalnum()):
        msg = f"run_id must be ASCII alphanumeric, got {run_id!r}"
        raise ValueError(msg)
    return run_id


def silver_run_prefix(run_id: str) -> str:
    """Return the key prefix holding every silver file of one run."""
    return f"{SILVER_RUNS}{_checked_run_id(run_id)}/"


def gold_run_prefix(run_id: str) -> str:
    """Return the key prefix holding every gold candidate file of one run."""
    return f"{GOLD_RUNS}{_checked_run_id(run_id)}/"


def published_key(publish_id: str) -> str:
    """Return the key of the publication record ``publish_id``."""
    if not is_ulid(publish_id):
        msg = f"publish_id must be a ULID, got {publish_id!r}"
        raise ValueError(msg)
    return f"{SILVER_PUBLISHED}{publish_id}{PUBLISHED_SUFFIX}"


def _published_id(key: str) -> str | None:
    stem = key.removeprefix(SILVER_PUBLISHED).removesuffix(PUBLISHED_SUFFIX)
    if f"{SILVER_PUBLISHED}{stem}{PUBLISHED_SUFFIX}" != key or not is_ulid(stem):
        return None
    return stem


def _release(data: bytes, publish_id: str) -> SilverRelease:
    document = json.loads(data)
    files = document["files"]
    base = document.get("base")
    release = SilverRelease(
        publish_id=str(document["publish_id"]),
        run_id=str(document["run_id"]),
        files={str(name): str(path) for name, path in files.items()},
        base=None if base is None else str(base),
    )
    if release.publish_id != publish_id or not (
        base is None or is_ulid(release.base or "")
    ):
        msg = "publish_id or base does not match the record key"
        raise ValueError(msg)
    return release


def _published_ids(lake: SilverStore, root: str) -> list[str]:
    return sorted(
        publish_id
        for key in lake.list(f"{root}{SILVER_PUBLISHED}")
        if (publish_id := _published_id(key.removeprefix(root))) is not None
    )


def _read(lake: SilverStore, publish_id: str, root: str) -> SilverRelease | None:
    key = f"{root}{published_key(publish_id)}"
    try:
        return _release(lake.get_bytes(key), publish_id)
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        logger.warning(
            "skipping malformed silver publication record %s: %s", key, error
        )
    return None


def _newest(lake: SilverStore, ids: Sequence[str], root: str) -> SilverRelease | None:
    for publish_id in reversed(ids):
        release = _read(lake, publish_id, root)
        if release is not None:
            return release
    return None


def published_ids(lake: SilverStore, root: str = "") -> list[str]:
    """Return the id of every publication record key, oldest first."""
    return _published_ids(lake, root)


def read_release(
    lake: SilverStore, publish_id: str, root: str = ""
) -> SilverRelease | None:
    """Return the release recorded as ``publish_id``, or None when malformed."""
    return _read(lake, publish_id, root)


def current_silver(lake: SilverStore, root: str = "") -> SilverRelease | None:
    """Return the newest valid published silver release, or None before the first.

    ``root`` is a key prefix the release lives under ("" in production).
    Records that cannot be read as a release are logged and skipped.
    """
    return _newest(lake, _published_ids(lake, root), root)


def silver_key(lake: SilverStore, source: str, dataset: str, root: str = "") -> str:
    """Return the bucket key of the published silver file of a dataset.

    Raises KeyNotFoundError when nothing is published for it yet.
    """
    release = current_silver(lake, root)
    name = f"{source}/{dataset}"
    if release is None or name not in release.files:
        msg = f"no published silver file for {name}"
        raise KeyNotFoundError(msg)
    return f"{root}{release.files[name]}"


def gold_key(lake: SilverStore, dataset: str, root: str = "") -> str:
    """Return the bucket key of the published gold candidate file of a dataset.

    Raises KeyNotFoundError when nothing is published for it yet.
    """
    release = current_silver(lake, root)
    name = f"{GOLD}/{dataset}"
    if release is None or name not in release.files:
        msg = f"no published gold file for {dataset}"
        raise KeyNotFoundError(msg)
    return f"{root}{release.files[name]}"


def _parquet_files(
    lake: SilverStore, prefix: str, depth: int, root: str
) -> dict[str, str]:
    files: dict[str, str] = {}
    for key in lake.list(f"{root}{prefix}"):
        relative = key.removeprefix(root)
        name = relative.removeprefix(prefix).removesuffix(PARQUET_SUFFIX)
        if relative.endswith(PARQUET_SUFFIX) and name.count("/") == depth:
            files[name] = relative
    return files


def run_files(lake: SilverStore, run_id: str, root: str = "") -> dict[str, str]:
    """Return the name and key of every file a run wrote.

    Silver files are named ``<source>/<dataset>`` and gold candidate files
    ``gold/<dataset>``. Raises ValueError when a silver source is named
    ``gold``, since its files would shadow the gold ones.
    """
    files = _parquet_files(lake, silver_run_prefix(run_id), 1, root)
    if any(name.split("/")[0] == GOLD for name in files):
        msg = f"silver source {GOLD!r} clashes with the gold datasets"
        raise ValueError(msg)
    gold = _parquet_files(lake, gold_run_prefix(run_id), 0, root)
    files.update({f"{GOLD}/{name}": key for name, key in gold.items()})
    return files


def _missed(
    lake: SilverStore, mine: SilverRelease, written: set[str], root: str
) -> bool:
    floor = mine.base or ""
    others: dict[str, str | None] = {}
    for publish_id in _published_ids(lake, root):
        if publish_id > floor and publish_id not in written:
            release = _read(lake, publish_id, root)
            if release is not None:
                others[publish_id] = release.base

    def built_on_mine(publish_id: str | None) -> bool:
        while publish_id is not None and publish_id > floor:
            if publish_id == mine.publish_id:
                return True
            publish_id = others.get(publish_id)
        return False

    return any(not built_on_mine(publish_id) for publish_id in others)


def _next_id(new_id: Callable[[], str], found: Sequence[str], written: set[str]) -> str:
    candidate = new_id()
    top = max([*found, *written], default="")
    return candidate if candidate > top else ulid_after(top)


def publish_silver(
    lake: SilverStore,
    run_id: str,
    new_id: Callable[[], str],
    root: str = "",
    now: Callable[[], datetime] = utc_now,
) -> SilverRelease | None:
    """Publish the files a run wrote on top of the current release.

    Raises StaleRunError when the run started MAX_RUN_AGE or more before
    ``now()``, at the start and again right before its first record is
    written; once a record of the run is live, a retry never raises it.
    Returns the new release, or None when the run wrote no silver or gold
    file. Each
    record is a new key named by a ULID above every record listed or written
    so far: ``new_id()``, or one above the largest when that is not higher.
    The publish is done when every valid record after its base, the newest
    included, is its own or built on it; otherwise the merge is redone on top of the
    newest valid record this call did not write. An id another publisher took
    first counts as a lost race too. Raises PublishConflictError
    after PUBLISH_ATTEMPTS tries.
    """
    check_run_fresh(run_id, now())
    built = run_files(lake, run_id, root)
    if not built:
        return None
    written: set[str] = set()
    for _ in range(PUBLISH_ATTEMPTS):
        found = _published_ids(lake, root)
        previous = _newest(
            lake,
            [publish_id for publish_id in found if publish_id not in written],
            root,
        )
        files = dict(previous.files) if previous is not None else {}
        files.update(built)
        release = SilverRelease(
            publish_id=_next_id(new_id, found, written),
            run_id=run_id,
            files=files,
            base=None if previous is None else previous.publish_id,
        )
        if not written:
            check_run_fresh(run_id, now())
        try:
            put_publication(
                lake, published_key(release.publish_id), release.to_json(), root
            )
        except KeyExistsError:
            logger.warning(
                "silver publish id %s was taken; retrying", release.publish_id
            )
            continue
        written.add(release.publish_id)
        if not _missed(lake, release, written, root):
            return release
    msg = f"silver run {run_id} kept racing other publishes; gave up"
    raise PublishConflictError(msg)
