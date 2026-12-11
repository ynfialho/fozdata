"""S3-compatible lake client. It writes only new keys and never deletes."""

import time
from collections.abc import Sequence
from typing import TYPE_CHECKING

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from lume_common.settings import Settings

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

PRECONDITION_FAILED = frozenset({"412", "PreconditionFailed"})
CONFLICT = frozenset({"409", "ConditionalRequestConflict"})
CONFLICT_ATTEMPTS = 4
CONFLICT_BACKOFF_S = 0.05
NOT_FOUND_CODES = frozenset({"404", "NoSuchKey", "NotFound"})


class KeyExistsError(Exception):
    """Raised when put_bytes targets a key that already exists."""


class KeyNotFoundError(Exception):
    """Raised when a key does not exist in the lake."""


def _code(error: ClientError) -> str:
    return str(error.response.get("Error", {}).get("Code", ""))


class LakeClient:
    """Put-if-absent, get, list and sign on one bucket. There is no delete."""

    __slots__ = ("__bucket", "__s3")

    def __init__(self, bucket: str, s3_client: "S3Client") -> None:
        """Wrap an S3 client; prefer from_settings, which builds a safe one."""
        self.__bucket = bucket
        self.__s3 = s3_client

    @classmethod
    def from_settings(cls, settings: Settings) -> "LakeClient":
        """Build a client from LUME_LAKE_* settings, which must carry credentials."""
        if settings.lake_access_key is None or settings.lake_secret_key is None:
            msg = "LUME_LAKE_ACCESS_KEY and LUME_LAKE_SECRET_KEY must be set"
            raise ValueError(msg)
        s3 = boto3.client(
            "s3",
            endpoint_url=settings.lake_endpoint_url,
            region_name=settings.lake_region,
            aws_access_key_id=settings.lake_access_key,
            aws_secret_access_key=settings.lake_secret_key.get_secret_value(),
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 5, "mode": "standard"},
            ),
        )
        return cls(settings.lake_bucket, s3)

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at key atomically, or raise KeyExistsError.

        A key already holding identical bytes counts as success, so a retried
        request that landed the first time is not reported as a conflict.
        """
        for attempt in range(1, CONFLICT_ATTEMPTS + 1):
            try:
                self.__s3.put_object(
                    Bucket=self.__bucket, Key=key, Body=data, IfNoneMatch="*"
                )
            except ClientError as error:
                code = _code(error)
                if code in PRECONDITION_FAILED:
                    self.__require_same(key, data, error)
                    return
                if code not in CONFLICT:
                    raise
                if attempt == CONFLICT_ATTEMPTS:
                    self.__require_same(key, data, error)
                    return
                time.sleep(CONFLICT_BACKOFF_S * attempt)
            else:
                return

    def __require_same(self, key: str, data: bytes, cause: ClientError) -> None:
        try:
            stored = self.get_bytes(key)
        except KeyNotFoundError:
            raise cause from None
        if stored != data:
            msg = f"lake key already exists: {key}"
            raise KeyExistsError(msg) from cause

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, or raise KeyNotFoundError."""
        try:
            response = self.__s3.get_object(Bucket=self.__bucket, Key=key)
        except ClientError as error:
            if _code(error) in NOT_FOUND_CODES:
                msg = f"lake key not found: {key}"
                raise KeyNotFoundError(msg) from error
            raise
        return response["Body"].read()

    def list(self, prefix: str) -> Sequence[str]:
        """Return every key under prefix, in lexicographic order."""
        paginator = self.__s3.get_paginator("list_objects_v2")
        return [
            key
            for page in paginator.paginate(Bucket=self.__bucket, Prefix=prefix)
            for item in page.get("Contents", [])
            if (key := item.get("Key")) is not None
        ]

    def exists(self, key: str) -> bool:
        """Return whether key exists."""
        try:
            self.__s3.head_object(Bucket=self.__bucket, Key=key)
        except ClientError as error:
            if _code(error) in NOT_FOUND_CODES:
                return False
            raise
        return True

    def signed_url(self, key: str, ttl_s: int) -> str:
        """Return a time-limited download URL for key."""
        return self.__s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": self.__bucket, "Key": key},
            ExpiresIn=ttl_s,
        )
