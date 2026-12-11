"""Lake key layout: raw runs and manifests per partition."""

from lume_common.types import Partition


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


def manifest_key(partition: Partition, schema_version: int) -> str:
    """Return the key of the partition manifest."""
    return f"{_partition_prefix(partition, schema_version)}/_manifest.json"
