"""Append-only S3-compatible lake client."""

from foz_lake.client import KeyExistsError, KeyNotFoundError, LakeClient, spool
from foz_lake.silver import (
    SilverRelease,
    current_silver,
    gold_key,
    publish_silver,
    silver_key,
)

__all__ = [
    "KeyExistsError",
    "KeyNotFoundError",
    "LakeClient",
    "SilverRelease",
    "current_silver",
    "gold_key",
    "publish_silver",
    "silver_key",
    "spool",
]
