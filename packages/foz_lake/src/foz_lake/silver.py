"""Silver releases: run-scoped Parquet files and append-only publication records.

A lake transform run writes every silver model under its own prefix,
``silver/_runs/<run_id>/<source>/<dataset>.parquet``, which no reader opens
until the run is published. Publishing writes one new object,
``silver/_published/<publish_id>.json``, after every model and test of the run
passed. It names the run and maps each ``<source>/<dataset>`` to the key of its
file. Datasets the run did not build keep the file of the release before, so a
run narrowed by ``--select`` does not hide the rest of silver.

Nothing is replaced: like partition manifests, publication records are a series
of new keys, and the highest ``publish_id`` (a ULID, so it sorts by time) is the
current release. A failed run publishes nothing, so readers keep the last good
release and never see files from two runs of one dataset.
"""

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Protocol

from foz_lake.client import KeyNotFoundError

SILVER_RUNS = "silver/_runs/"
SILVER_PUBLISHED = "silver/_published/"
PUBLISHED_SUFFIX = ".json"
PARQUET_SUFFIX = ".parquet"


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

    def to_json(self) -> bytes:
        """Return the publication record as JSON bytes."""
        document = {
            "publish_id": self.publish_id,
            "run_id": self.run_id,
            "files": dict(sorted(self.files.items())),
        }
        return json.dumps(document, indent=2).encode()


def _require_id(name: str, value: str) -> None:
    if not (value and value.isascii() and value.isalnum()):
        msg = f"{name} must be ASCII alphanumeric, got {value!r}"
        raise ValueError(msg)


def silver_run_prefix(run_id: str) -> str:
    """Return the key prefix holding every silver file of one run."""
    _require_id("run_id", run_id)
    return f"{SILVER_RUNS}{run_id}/"


def published_key(publish_id: str) -> str:
    """Return the key of the publication record ``publish_id``."""
    _require_id("publish_id", publish_id)
    return f"{SILVER_PUBLISHED}{publish_id}{PUBLISHED_SUFFIX}"


def _published_id(key: str) -> str | None:
    stem = key.removeprefix(SILVER_PUBLISHED).removesuffix(PUBLISHED_SUFFIX)
    if f"{SILVER_PUBLISHED}{stem}{PUBLISHED_SUFFIX}" != key:
        return None
    if not (stem and stem.isascii() and stem.isalnum()):
        return None
    return stem


def _release(data: bytes, key: str) -> SilverRelease:
    try:
        document = json.loads(data)
        files = document["files"]
        release = SilverRelease(
            publish_id=str(document["publish_id"]),
            run_id=str(document["run_id"]),
            files={str(name): str(path) for name, path in files.items()},
        )
    except (ValueError, KeyError, TypeError, AttributeError) as error:
        msg = f"silver publication record {key} is malformed: {error}"
        raise ValueError(msg) from error
    return release


def current_silver(lake: SilverStore, root: str = "") -> SilverRelease | None:
    """Return the latest published silver release, or None before the first.

    ``root`` is a key prefix the release lives under ("" in production). Raises
    ValueError when the latest publication record is malformed.
    """
    found = [
        (publish_id, key)
        for key in lake.list(f"{root}{SILVER_PUBLISHED}")
        if (publish_id := _published_id(key.removeprefix(root))) is not None
    ]
    if not found:
        return None
    _, key = max(found)
    return _release(lake.get_bytes(key), key)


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


def publish_silver(
    lake: SilverStore, run_id: str, publish_id: str, root: str = ""
) -> SilverRelease | None:
    """Publish the files a run wrote on top of the current release.

    Returns the new release, or None when the run wrote no silver file. The
    record is a new key, written with put-if-absent semantics.
    """
    built = run_files(lake, run_id, root)
    if not built:
        return None
    previous = current_silver(lake, root)
    files = dict(previous.files) if previous is not None else {}
    files.update(built)
    release = SilverRelease(publish_id=publish_id, run_id=run_id, files=files)
    lake.put_bytes(f"{root}{published_key(publish_id)}", release.to_json())
    return release
