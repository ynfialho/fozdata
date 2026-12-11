"""Lake key layout: raw runs and append-only manifest versions per partition.

Every key is written once and never replaced. A partition's manifest is not a
single mutable object but a series of versions under ``_manifest/``, one per
state change, keyed by a zero-padded sequence number. The highest sequence is
the current manifest. ``_`` is not alphanumeric, so the manifest folder can
never collide with a run folder.
"""

from lume_common.types import Partition

MANIFEST_DIR = "_manifest"
MANIFEST_SUFFIX = ".json"
SEQUENCE_DIGITS = 10
MAX_SEQUENCE = 10**SEQUENCE_DIGITS - 1


def _partition_prefix(partition: Partition, schema_version: int) -> str:
    if schema_version < 1:
        msg = "schema_version must be a positive integer"
        raise ValueError(msg)
    return (
        f"raw/{partition.source}/{partition.dataset}/v{schema_version}/{partition.key}"
    )


def raw_run_prefix(partition: Partition, schema_version: int, run_id: str) -> str:
    """Return the key prefix holding every part file of one run."""
    if not (run_id.isascii() and run_id.isalnum()):
        msg = f"run_id must be ASCII alphanumeric, got {run_id!r}"
        raise ValueError(msg)
    return f"{_partition_prefix(partition, schema_version)}/{run_id}/"


def manifest_prefix(partition: Partition, schema_version: int) -> str:
    """Return the key prefix holding every manifest version of a partition."""
    return f"{_partition_prefix(partition, schema_version)}/{MANIFEST_DIR}/"


def manifest_key(partition: Partition, schema_version: int, sequence: int) -> str:
    """Return the key of manifest version ``sequence`` (1-based) of a partition.

    The sequence is zero-padded so lexicographic and numeric order agree.
    """
    if not 1 <= sequence <= MAX_SEQUENCE:
        msg = f"manifest sequence must be between 1 and {MAX_SEQUENCE}"
        raise ValueError(msg)
    prefix = manifest_prefix(partition, schema_version)
    return f"{prefix}{sequence:0{SEQUENCE_DIGITS}d}{MANIFEST_SUFFIX}"


def manifest_sequence(key: str) -> int | None:
    """Return the sequence encoded in a manifest version key, or None."""
    name = key.rpartition("/")[2]
    stem = name.removesuffix(MANIFEST_SUFFIX)
    if (
        stem == name
        or len(stem) != SEQUENCE_DIGITS
        or not (stem.isascii() and stem.isdigit())
    ):
        return None
    return int(stem) or None
