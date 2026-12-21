"""Lake retention: the one place the lake deletes objects.

Every lake transform run writes a full copy of silver and gold under
``silver/_runs/<run_id>/`` and ``gold/_runs/<run_id>/``. Once newer releases
stop naming a run, its folders are dead weight. ``plan_gc`` decides which run
folders may go; ``sweep`` deletes them.

A run is kept when any file of one of the newest ``keep_releases`` valid
publication records lives under its prefixes, or when its run id, a ULID, is
younger than ``min_age_days``, which protects runs still in flight and recent
failed runs kept for debugging. Folders whose name is not a ULID are left
alone and reported. Nothing outside those two prefixes is ever deleted:
``delete_run_objects`` refuses any key that is not inside a ULID run folder,
and it is the only delete call in foz_lake.
"""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Protocol

from foz_common.errors import FozError

from foz_lake.client import PART_SIZE, LakeClient
from foz_lake.silver import (
    GOLD_RUNS,
    SILVER_RUNS,
    ULID_DIGITS,
    ULID_LENGTH,
    SilverRelease,
    is_ulid,
    published_ids,
    read_release,
)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

RUN_PREFIXES = (SILVER_RUNS, GOLD_RUNS)
DELETE_BATCH = 1000
ULID_TIME_LENGTH = 10
ULID_BITS = 5
MS_PER_SECOND = 1000
REFERENCED = "referenced"
YOUNG = "young"
RUN_KEY = re.compile(rf"(silver|gold)/_runs/[{ULID_DIGITS}]{{{ULID_LENGTH}}}/")
RUN_FOLDER = re.compile(r"(silver|gold)/_runs/([^/]+)/")


class GcRefusedError(FozError):
    """Raised when the publication records do not allow a safe collection."""


class ForbiddenKeyError(ValueError):
    """Raised when a key to delete is not inside a ULID run folder."""


@dataclass(frozen=True)
class LakeObject:
    """One object of the lake and its size in bytes."""

    key: str
    size: int


class RunStore(Protocol):
    """The lake operations a retention plan needs."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at a new key."""
        ...

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, or raise KeyNotFoundError."""
        ...

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under prefix, in lexicographic order."""
        ...

    def objects(self, prefix: str) -> Sequence[LakeObject]:
        """Return every object under prefix with its size."""
        ...


@dataclass(frozen=True)
class RunFolders:
    """The silver and gold objects of one run."""

    run_id: str
    objects: tuple[LakeObject, ...]

    @property
    def size(self) -> int:
        """Return the bytes the run holds."""
        return sum(item.size for item in self.objects)


@dataclass(frozen=True)
class GcPlan:
    """What a collection deletes, keeps and leaves alone."""

    root: str
    newest: str
    releases: tuple[str, ...]
    doomed: tuple[RunFolders, ...]
    kept: Mapping[str, str]
    ignored: tuple[str, ...] = field(default=())

    @property
    def object_count(self) -> int:
        """Return how many objects the plan deletes."""
        return sum(len(run.objects) for run in self.doomed)

    @property
    def size(self) -> int:
        """Return how many bytes the plan deletes."""
        return sum(run.size for run in self.doomed)


def check_run_keys(keys: Sequence[str], root: str = "") -> None:
    """Raise ForbiddenKeyError unless every key is inside a ULID run folder."""
    for key in keys:
        relative = key.removeprefix(root)
        if not key.startswith(root) or RUN_KEY.match(relative) is None:
            msg = f"refusing to delete {key!r}: not under (silver|gold)/_runs/<ULID>/"
            raise ForbiddenKeyError(msg)


def ulid_time(value: str) -> datetime:
    """Return the creation time a ULID carries in its first ten characters."""
    if not is_ulid(value):
        msg = f"not a ULID: {value!r}"
        raise ValueError(msg)
    millis = 0
    for character in value[:ULID_TIME_LENGTH]:
        millis = (millis << ULID_BITS) | ULID_DIGITS.index(character)
    return datetime.fromtimestamp(millis / MS_PER_SECOND, UTC)


def _run_of(key: str) -> str | None:
    found = RUN_FOLDER.match(key)
    return None if found is None else found.group(2)


def _recent_releases(
    store: RunStore, keep_releases: int, root: str
) -> list[SilverRelease]:
    ids = published_ids(store, root)
    if not ids:
        msg = "no publication record exists; nothing marks a run as live"
        raise GcRefusedError(msg)
    if read_release(store, ids[-1], root) is None:
        msg = f"the newest publication record {ids[-1]} cannot be read"
        raise GcRefusedError(msg)
    releases: list[SilverRelease] = []
    for publish_id in reversed(ids):
        release = read_release(store, publish_id, root)
        if release is not None:
            releases.append(release)
            if len(releases) == keep_releases:
                break
    return releases


def _referenced(releases: Sequence[SilverRelease]) -> set[str]:
    runs: set[str] = set()
    for release in releases:
        runs.add(release.run_id)
        for key in release.files.values():
            run_id = _run_of(key)
            if run_id is not None:
                runs.add(run_id)
    return runs


def plan_gc(
    store: RunStore,
    now: datetime,
    keep_releases: int,
    min_age_days: int,
    root: str = "",
) -> GcPlan:
    """Return which run folders a collection deletes.

    Raises GcRefusedError when no publication record exists or the newest one
    is malformed, and ValueError when keep_releases is below one or
    min_age_days is negative.
    """
    if keep_releases < 1 or min_age_days < 0:
        msg = "keep_releases must be at least 1 and min_age_days at least 0"
        raise ValueError(msg)
    releases = _recent_releases(store, keep_releases, root)
    referenced = _referenced(releases)
    cutoff = now - timedelta(days=min_age_days)
    runs: dict[str, list[LakeObject]] = {}
    ignored: set[str] = set()
    for prefix in RUN_PREFIXES:
        for item in store.objects(f"{root}{prefix}"):
            relative = item.key.removeprefix(root)
            run_id = _run_of(relative)
            if run_id is None or not is_ulid(run_id):
                folder = relative.removeprefix(prefix).split("/")[0]
                ignored.add(f"{prefix}{folder}")
                continue
            runs.setdefault(run_id, []).append(item)
    kept: dict[str, str] = {}
    doomed: list[RunFolders] = []
    for run_id, items in sorted(runs.items()):
        if run_id in referenced:
            kept[run_id] = REFERENCED
        elif ulid_time(run_id) > cutoff:
            kept[run_id] = YOUNG
        else:
            doomed.append(RunFolders(run_id, tuple(items)))
    return GcPlan(
        root=root,
        newest=releases[0].publish_id,
        releases=tuple(release.publish_id for release in releases),
        doomed=tuple(doomed),
        kept=kept,
        ignored=tuple(sorted(ignored)),
    )


class RunLake(LakeClient):
    """A lake client that can also size and delete run folders."""

    __slots__ = ("_bucket", "_s3")

    def __init__(
        self, bucket: str, s3_client: "S3Client", part_size: int = PART_SIZE
    ) -> None:
        """Wrap an S3 client; prefer from_settings, which builds a safe one."""
        super().__init__(bucket, s3_client, part_size)
        self._bucket = bucket
        self._s3 = s3_client

    def objects(self, prefix: str) -> Sequence[LakeObject]:
        """Return every object under prefix with its size."""
        paginator = self._s3.get_paginator("list_objects_v2")
        return [
            LakeObject(key, item.get("Size", 0))
            for page in paginator.paginate(Bucket=self._bucket, Prefix=prefix)
            for item in page.get("Contents", [])
            if (key := item.get("Key")) is not None
        ]

    def delete_run_objects(self, keys: Sequence[str], root: str = "") -> None:
        """Delete keys in batches after checking each is inside a run folder.

        Raises ForbiddenKeyError, deleting nothing, when any key is outside
        ``<root>(silver|gold)/_runs/<ULID>/``, and RuntimeError when the store
        reports a key it could not delete.
        """
        check_run_keys(keys, root)
        for start in range(0, len(keys), DELETE_BATCH):
            batch = keys[start : start + DELETE_BATCH]
            response = self._s3.delete_objects(
                Bucket=self._bucket,
                Delete={"Objects": [{"Key": key} for key in batch], "Quiet": True},
            )
            errors = response.get("Errors", [])
            if errors:
                msg = f"the lake refused to delete {len(errors)} objects: {errors[0]}"
                raise RuntimeError(msg)


def sweep(lake: RunLake, plan: GcPlan) -> int:
    """Delete every object of the plan's doomed runs; return how many."""
    keys = [item.key for run in plan.doomed for item in run.objects]
    lake.delete_run_objects(keys, plan.root)
    return len(keys)
