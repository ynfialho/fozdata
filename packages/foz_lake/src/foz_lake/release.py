"""Release keys: the one module that writes or deletes them.

A release is what readers open: the publication records under
``silver/_published/``, the batch records under ``gold/_batches/``, and the
run folders under ``silver/_runs/`` and ``gold/_runs/`` the records point at.
Every put of a publication or batch record and every delete of a run object
goes through the functions here, which refuse a key outside its own layout, so
no other module can write or remove a release key by accident. A semgrep rule
(``lake-release-writes``) keeps it that way. Building keys, listing them and
reading records stay with ``silver`` and ``history``.

``dbt`` writes the run folders themselves, outside Python.
"""

import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

SILVER_RUNS = "silver/_runs/"
GOLD_RUNS = "gold/_runs/"
SILVER_PUBLISHED = "silver/_published/"
BATCHES = "gold/_batches/"
_ULID = "[0-9A-HJKMNP-TV-Z]{26}"
RUN_KEY = re.compile(rf"(silver|gold)/_runs/{_ULID}/")
PUBLISHED_KEY = re.compile(rf"{SILVER_PUBLISHED}{_ULID}\.json")
BATCH_KEY = re.compile(rf"{BATCHES}[a-z][a-z0-9_]*/{_ULID}\.json")


class ForbiddenKeyError(ValueError):
    """Raised when a key to write or delete is outside its release layout."""


class RecordWriter(Protocol):
    """The lake operation a record write needs."""

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at a new key."""
        ...


def check_run_keys(keys: Sequence[str], root: str = "") -> None:
    """Raise ForbiddenKeyError unless every key is inside a ULID run folder."""
    for key in keys:
        relative = key.removeprefix(root)
        if not key.startswith(root) or RUN_KEY.match(relative) is None:
            msg = f"refusing to delete {key!r}: not under (silver|gold)/_runs/<ULID>/"
            raise ForbiddenKeyError(msg)


def _check_record_key(key: str, layout: re.Pattern[str]) -> None:
    if layout.fullmatch(key) is None:
        msg = f"refusing to write {key!r}: not a release record key"
        raise ForbiddenKeyError(msg)


def put_publication(lake: RecordWriter, key: str, data: bytes, root: str = "") -> None:
    """Write a publication record at ``silver/_published/<ULID>.json`` under root.

    Raises ForbiddenKeyError, writing nothing, for any other key, and whatever
    the lake raises, KeyExistsError included, when it cannot write.
    """
    _check_record_key(key, PUBLISHED_KEY)
    lake.put_bytes(f"{root}{key}", data)


def put_batch_record(lake: RecordWriter, key: str, data: bytes, root: str = "") -> None:
    """Write a batch record at ``gold/_batches/<dataset>/<ULID>.json`` under root.

    Raises ForbiddenKeyError, writing nothing, for any other key, and whatever
    the lake raises, KeyExistsError included, when it cannot write.
    """
    _check_record_key(key, BATCH_KEY)
    lake.put_bytes(f"{root}{key}", data)


def delete_run_objects(
    s3: "S3Client", bucket: str, keys: Sequence[str], root: str = ""
) -> None:
    """Delete up to 1000 keys after checking each is inside a run folder.

    Raises ForbiddenKeyError, deleting nothing, when any key is outside
    ``<root>(silver|gold)/_runs/<ULID>/``, and RuntimeError when the store
    reports a key it could not delete.
    """
    check_run_keys(keys, root)
    response = s3.delete_objects(
        Bucket=bucket,
        Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True},
    )
    errors = response.get("Errors", [])
    if errors:
        msg = f"the lake refused to delete {len(errors)} objects: {errors[0]}"
        raise RuntimeError(msg)
