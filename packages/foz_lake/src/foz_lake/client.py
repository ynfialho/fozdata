"""S3-compatible lake client. It writes only new keys and never deletes.

Large objects go up with ``put_stream``, a multipart upload of fixed-size
parts, and come back with ``open_stream``, a buffered reader over the
response body, so neither side holds a whole object in memory.
"""

import hashlib
import io
import shutil
import tempfile
import time
from collections.abc import Generator, Iterable, Sequence
from contextlib import contextmanager
from typing import IO, TYPE_CHECKING, Any, Self
from urllib.parse import urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, InvalidRegionError
from foz_common.errors import ConfigurationError, FozError
from foz_common.logging import get_logger
from foz_common.settings import Settings

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_s3.type_defs import CompletedPartTypeDef

ENDPOINT_SCHEMES = frozenset({"http", "https"})
PRECONDITION_FAILED = frozenset({"412", "PreconditionFailed"})
CONFLICT = frozenset({"409", "ConditionalRequestConflict"})
CONFLICT_ATTEMPTS = 4
CONFLICT_BACKOFF_S = 0.05
NOT_FOUND_CODES = frozenset({"404", "NoSuchKey", "NotFound"})
MIB = 1 << 20
PART_SIZE = 8 * MIB
MIN_PART_SIZE = 5 * MIB
READ_BUFFER = MIB
SPOOL_MEMORY = 32 * MIB
DEFAULT_TIMEOUT_S = 60.0
DEFAULT_ATTEMPTS = 6

logger = get_logger(__name__)


class KeyExistsError(FozError):
    """Raised when put_bytes targets a key that already exists."""


class KeyNotFoundError(FozError):
    """Raised when a key does not exist in the lake."""


def _require_endpoint(endpoint_url: str | None) -> None:
    if endpoint_url is None:
        return
    try:
        parts = urlsplit(endpoint_url)
        valid = parts.scheme in ENDPOINT_SCHEMES and bool(parts.hostname)
        _ = parts.port
    except ValueError:
        valid = False
    if not valid:
        msg = "FOZ_LAKE_ENDPOINT_URL must be http(s)://host[:port]"
        raise ConfigurationError(msg)


def _code(error: ClientError) -> str:
    return str(error.response.get("Error", {}).get("Code", ""))


class _BodyReader(io.RawIOBase):
    def __init__(self, body: Any) -> None:
        self._body = body

    def readable(self) -> bool:
        return True

    def readinto(self, buffer: Any) -> int:
        view = memoryview(buffer).cast("B")
        data: bytes = self._body.read(len(view))
        view[: len(data)] = data
        return len(data)

    def close(self) -> None:
        if not self.closed:
            self._body.close()
        super().close()


def multipart_etag(parts: "Sequence[CompletedPartTypeDef]") -> str:
    """Return the S3 ETag of an object completed from ``parts``.

    It is the md5 of the concatenated part md5s, then ``-<part count>``, so
    two uploads of the same bytes in the same part size have the same ETag.
    """
    digests = b"".join(bytes.fromhex(part.get("ETag", "").strip('"')) for part in parts)
    combined = hashlib.md5(digests, usedforsecurity=False).hexdigest()
    return f"{combined}-{len(parts)}"


@contextmanager
def spool(stream: IO[bytes], memory: int = SPOOL_MEMORY) -> Generator[IO[bytes]]:
    """Copy a stream into a seekable temporary file, rewound to the start.

    Up to ``memory`` bytes stay in memory; the rest goes to disk, so a
    reader that must seek (such as zipfile) never holds a whole object. The
    copy is discarded when the context exits.
    """
    with tempfile.SpooledTemporaryFile(max_size=memory) as copy:
        shutil.copyfileobj(stream, copy, READ_BUFFER)
        copy.seek(0)
        yield copy


class LakeClient:
    """Put-if-absent, get, list and sign on one bucket. There is no delete."""

    __slots__ = ("__bucket", "__part_size", "__s3")

    def __init__(
        self, bucket: str, s3_client: "S3Client", part_size: int = PART_SIZE
    ) -> None:
        """Wrap an S3 client; prefer from_settings, which builds a safe one.

        ``part_size`` is the size of every multipart part but the last.
        """
        if part_size < MIN_PART_SIZE:
            msg = f"part_size must be at least {MIN_PART_SIZE} bytes"
            raise ValueError(msg)
        self.__bucket = bucket
        self.__s3 = s3_client
        self.__part_size = part_size

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        timeout_s: float = DEFAULT_TIMEOUT_S,
        max_attempts: int = DEFAULT_ATTEMPTS,
    ) -> Self:
        """Build a client from FOZ_LAKE_* settings, which must carry credentials.

        ``timeout_s`` bounds each connect and each read of a request, which is
        sent at most ``max_attempts`` times.
        """
        if settings.lake_access_key is None or settings.lake_secret_key is None:
            msg = "FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
            raise ConfigurationError(msg)
        _require_endpoint(settings.lake_endpoint_url)
        try:
            s3 = boto3.client(
                "s3",
                endpoint_url=settings.lake_endpoint_url,
                region_name=settings.lake_region,
                aws_access_key_id=settings.lake_access_key,
                aws_secret_access_key=settings.lake_secret_key.get_secret_value(),
                config=Config(
                    signature_version="s3v4",
                    s3={"addressing_style": "path"},
                    connect_timeout=timeout_s,
                    read_timeout=timeout_s,
                    retries={"total_max_attempts": max_attempts, "mode": "standard"},
                ),
            )
        except InvalidRegionError:
            msg = "FOZ_LAKE_REGION is not a region name the S3 client accepts"
            raise ConfigurationError(msg) from None
        except ValueError:
            msg = "FOZ_LAKE_ENDPOINT_URL is not an endpoint the S3 client accepts"
            raise ConfigurationError(msg) from None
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

    def put_stream(self, key: str, chunks: Iterable[bytes]) -> None:
        """Write the concatenated chunks at a new key, or raise KeyExistsError.

        The chunks are uploaded in parts of exactly ``part_size`` bytes (the
        last may be shorter), one at a time, so memory holds one part plus
        one chunk whatever the object size. A stream shorter than one part
        is written with put_bytes. The key appears only when the upload
        completes; any error aborts the upload and leaves nothing at the key.

        Completion has put_bytes semantics: a conflict is retried, and a key
        already holding an object with the same multipart ETag (same parts,
        same bytes) counts as success, so a retried upload that landed the
        first time is not reported as a conflict.
        """
        pending = bytearray()
        source = iter(chunks)
        for chunk in source:
            pending += chunk
            if len(pending) >= self.__part_size:
                self.__multipart(key, pending, source)
                return
        self.put_bytes(key, bytes(pending))

    def __multipart(self, key: str, pending: bytearray, rest: Iterable[bytes]) -> None:
        upload = self.__s3.create_multipart_upload(Bucket=self.__bucket, Key=key)
        upload_id = upload["UploadId"]
        try:
            parts = self.__upload_parts(key, upload_id, pending, rest)
            self.__complete(key, upload_id, parts)
        except BaseException:
            self.__abort(key, upload_id)
            raise

    def __abort(self, key: str, upload_id: str) -> None:
        try:
            self.__s3.abort_multipart_upload(
                Bucket=self.__bucket, Key=key, UploadId=upload_id
            )
        except Exception:
            logger.exception("could not abort the multipart upload of %s", key)

    def __complete(
        self, key: str, upload_id: str, parts: list["CompletedPartTypeDef"]
    ) -> None:
        for attempt in range(1, CONFLICT_ATTEMPTS + 1):
            try:
                self.__s3.complete_multipart_upload(
                    Bucket=self.__bucket,
                    Key=key,
                    UploadId=upload_id,
                    MultipartUpload={"Parts": parts},
                    IfNoneMatch="*",
                )
            except ClientError as error:
                code = _code(error)
                last = attempt == CONFLICT_ATTEMPTS
                if code in PRECONDITION_FAILED or (code in CONFLICT and last):
                    self.__require_same_parts(key, parts, error)
                    self.__abort(key, upload_id)
                    return
                if code not in CONFLICT:
                    raise
                time.sleep(CONFLICT_BACKOFF_S * attempt)
            else:
                return

    def __require_same_parts(
        self, key: str, parts: list["CompletedPartTypeDef"], cause: ClientError
    ) -> None:
        try:
            stored = self.__s3.head_object(Bucket=self.__bucket, Key=key)
        except ClientError as error:
            if _code(error) in NOT_FOUND_CODES:
                raise cause from None
            raise
        if stored.get("ETag", "").strip('"') != multipart_etag(parts):
            msg = f"lake key already exists: {key}"
            raise KeyExistsError(msg) from cause

    def __upload_parts(
        self, key: str, upload_id: str, pending: bytearray, rest: Iterable[bytes]
    ) -> list["CompletedPartTypeDef"]:
        parts: list[CompletedPartTypeDef] = []
        self.__drain(key, upload_id, pending, parts)
        for chunk in rest:
            pending += chunk
            self.__drain(key, upload_id, pending, parts)
        if pending:
            parts.append(
                self.__upload_part(key, upload_id, len(parts) + 1, bytes(pending))
            )
        return parts

    def __drain(
        self,
        key: str,
        upload_id: str,
        pending: bytearray,
        parts: list["CompletedPartTypeDef"],
    ) -> None:
        while len(pending) >= self.__part_size:
            body = bytes(pending[: self.__part_size])
            del pending[: self.__part_size]
            parts.append(self.__upload_part(key, upload_id, len(parts) + 1, body))

    def __upload_part(
        self, key: str, upload_id: str, number: int, body: bytes
    ) -> "CompletedPartTypeDef":
        response = self.__s3.upload_part(
            Bucket=self.__bucket,
            Key=key,
            UploadId=upload_id,
            PartNumber=number,
            Body=body,
        )
        return {"ETag": response["ETag"], "PartNumber": number}

    def open_stream(self, key: str) -> IO[bytes]:
        """Return a buffered reader over the content at key; close it after use.

        Raises KeyNotFoundError when the key does not exist.
        """
        try:
            response = self.__s3.get_object(Bucket=self.__bucket, Key=key)
        except ClientError as error:
            if _code(error) in NOT_FOUND_CODES:
                msg = f"lake key not found: {key}"
                raise KeyNotFoundError(msg) from error
            raise
        return io.BufferedReader(_BodyReader(response["Body"]), READ_BUFFER)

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
