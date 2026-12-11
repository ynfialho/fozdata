"""S3-compatible lake client. It writes only new keys and never deletes."""

from collections.abc import Sequence
from typing import TYPE_CHECKING

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from lume_common.settings import Settings

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

PRECONDITION_FAILED = "412"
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

    def __init__(
        self,
        bucket: str,
        access_key: str,
        secret_key: str,
        endpoint_url: str | None = None,
        region: str = "us-east-1",
    ) -> None:
        """Connect lazily to the bucket; no request is made here."""
        self.__bucket = bucket
        self.__s3: S3Client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=region,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
                retries={"max_attempts": 5, "mode": "standard"},
            ),
        )

    @classmethod
    def from_settings(cls, settings: Settings) -> "LakeClient":
        """Build a client from LUME_LAKE_* settings."""
        return cls(
            bucket=settings.lake_bucket,
            access_key=settings.lake_access_key,
            secret_key=settings.lake_secret_key.get_secret_value(),
            endpoint_url=settings.lake_endpoint_url,
            region=settings.lake_region,
        )

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at key atomically, or raise KeyExistsError if it exists."""
        try:
            self.__s3.put_object(
                Bucket=self.__bucket, Key=key, Body=data, IfNoneMatch="*"
            )
        except ClientError as error:
            if _code(error) in {PRECONDITION_FAILED, "PreconditionFailed"}:
                msg = f"lake key already exists: {key}"
                raise KeyExistsError(msg) from error
            raise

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
