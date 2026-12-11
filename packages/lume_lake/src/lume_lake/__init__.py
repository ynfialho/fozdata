"""Append-only S3-compatible lake client."""

from lume_lake.client import KeyExistsError, KeyNotFoundError, LakeClient, spool

__all__ = ["KeyExistsError", "KeyNotFoundError", "LakeClient", "spool"]
