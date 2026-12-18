"""Silver releases: run-scoped Parquet files and append-only publication records.

A lake transform run writes every silver model under its own prefix,
``silver/_runs/<run_id>/<source>/<dataset>.parquet``, which no reader opens
until the run is published. Publishing writes one new object,
``silver/_published/<publish_id>.json``, after every model and test of the run
passed. It names the run, the release it was merged on (``base``), and maps
each ``<source>/<dataset>`` to the key of its file. Datasets the run did not
build keep the file of the base release, so a run narrowed by ``--select`` does
not hide the rest of silver.

Nothing is replaced: like partition manifests, publication records are a series
of new keys, and the highest ``publish_id`` is the current release. A
``publish_id`` is a ULID (26 Crockford base32 characters, sorting by time);
keys under ``_published/`` with any other stem are ignored. A failed run
publishes nothing, so readers keep the last good release and never see files
from two runs of one dataset.

Publishes are expected from one job at a time (the pipeline cron runs a single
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
from typing import Protocol

from foz_lake.client import KeyNotFoundError

SILVER_RUNS = "silver/_runs/"
SILVER_PUBLISHED = "silver/_published/"
PUBLISHED_SUFFIX = ".json"
PARQUET_SUFFIX = ".parquet"
ULID_ALPHABET = frozenset("0123456789ABCDEFGHJKMNPQRSTVWXYZ")
ULID_LENGTH = 26
PUBLISH_ATTEMPTS = 5


class PublishConflictError(Exception):
    """Raised when concurrent publishes keep racing past the retry budget."""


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


def silver_run_prefix(run_id: str) -> str:
    """Return the key prefix holding every silver file of one run."""
    if not (run_id and run_id.isascii() and run_id.isalnum()):
        msg = f"run_id must be ASCII alphanumeric, got {run_id!r}"
        raise ValueError(msg)
    return f"{SILVER_RUNS}{run_id}/"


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


def _release(data: bytes, key: str) -> SilverRelease:
    try:
        document = json.loads(data)
        files = document["files"]
        base = document.get("base")
        release = SilverRelease(
            publish_id=str(document["publish_id"]),
            run_id=str(document["run_id"]),
            files={str(name): str(path) for name, path in files.items()},
            base=None if base is None else str(base),
        )
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        msg = f"silver publication record {key} is malformed: {error}"
        raise ValueError(msg) from error
    return release


def _published_ids(lake: SilverStore, root: str) -> list[str]:
    return sorted(
        publish_id
        for key in lake.list(f"{root}{SILVER_PUBLISHED}")
        if (publish_id := _published_id(key.removeprefix(root))) is not None
    )


def _read(lake: SilverStore, publish_id: str, root: str) -> SilverRelease:
    key = f"{root}{published_key(publish_id)}"
    return _release(lake.get_bytes(key), key)


def current_silver(lake: SilverStore, root: str = "") -> SilverRelease | None:
    """Return the latest published silver release, or None before the first.

    ``root`` is a key prefix the release lives under ("" in production). Raises
    ValueError when the latest publication record is malformed.
    """
    found = _published_ids(lake, root)
    if not found:
        return None
    return _read(lake, found[-1], root)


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


def run_files(lake: SilverStore, run_id: str, root: str = "") -> dict[str, str]:
    """Return ``<source>/<dataset>`` to key for every file a run wrote."""
    prefix = silver_run_prefix(run_id)
    files: dict[str, str] = {}
    for key in lake.list(f"{root}{prefix}"):
        relative = key.removeprefix(root)
        name = relative.removeprefix(prefix).removesuffix(PARQUET_SUFFIX)
        if relative.endswith(PARQUET_SUFFIX) and name.count("/") == 1:
            files[name] = relative
    return files


def _missed(
    lake: SilverStore, mine: SilverRelease, written: set[str], root: str
) -> bool:
    floor = mine.base or ""
    others = {
        found: _read(lake, found, root).base
        for found in _published_ids(lake, root)
        if found > floor and found not in written
    }

    def built_on_mine(publish_id: str | None) -> bool:
        while publish_id is not None and publish_id > floor:
            if publish_id == mine.publish_id:
                return True
            publish_id = others.get(publish_id)
        return False

    return any(not built_on_mine(found) for found in others)


def _newest_other(
    lake: SilverStore, written: set[str], root: str
) -> SilverRelease | None:
    found = [
        publish_id
        for publish_id in _published_ids(lake, root)
        if publish_id not in written
    ]
    return _read(lake, found[-1], root) if found else None


def publish_silver(
    lake: SilverStore,
    run_id: str,
    new_id: Callable[[], str],
    root: str = "",
) -> SilverRelease | None:
    """Publish the files a run wrote on top of the current release.

    Returns the new release, or None when the run wrote no silver file. Each
    record is a new key named by ``new_id()``, a ULID. When a concurrent
    publish slipped past this one, the merge is redone on top of the newest
    record this call did not write; raises PublishConflictError after
    PUBLISH_ATTEMPTS tries.
    """
    built = run_files(lake, run_id, root)
    if not built:
        return None
    written: set[str] = set()
    for _ in range(PUBLISH_ATTEMPTS):
        previous = _newest_other(lake, written, root)
        files = dict(previous.files) if previous is not None else {}
        files.update(built)
        release = SilverRelease(
            publish_id=new_id(),
            run_id=run_id,
            files=files,
            base=None if previous is None else previous.publish_id,
        )
        lake.put_bytes(f"{root}{published_key(release.publish_id)}", release.to_json())
        written.add(release.publish_id)
        if not _missed(lake, release, written, root):
            return release
    msg = f"silver run {run_id} kept racing other publishes; gave up"
    raise PublishConflictError(msg)
