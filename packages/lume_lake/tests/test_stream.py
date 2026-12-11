"""Streaming writes and reads on the local MinIO, plus abort on fake S3."""

import hashlib
import io
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, cast

import boto3
import pytest
from botocore.exceptions import ClientError
from lume_common.settings import Settings
from lume_lake import KeyExistsError, KeyNotFoundError, LakeClient, spool
from lume_lake.client import CONFLICT_ATTEMPTS, MIB, MIN_PART_SIZE, multipart_etag

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_s3.type_defs import CompletedPartTypeDef

PART = MIN_PART_SIZE
CHUNK = MIB


class StreamFailedError(Exception):
    pass


@pytest.fixture(scope="module")
def small_parts(lake_settings: Settings, lake: LakeClient) -> LakeClient:
    secret = lake_settings.lake_secret_key
    assert secret is not None
    s3 = boto3.client(
        "s3",
        endpoint_url=lake_settings.lake_endpoint_url,
        region_name=lake_settings.lake_region,
        aws_access_key_id=lake_settings.lake_access_key,
        aws_secret_access_key=secret.get_secret_value(),
    )
    return LakeClient(lake_settings.lake_bucket, s3, part_size=PART)


def blocks(total: int, size: int = CHUNK) -> Iterator[bytes]:
    sent = 0
    index = 0
    while sent < total:
        length = min(size, total - sent)
        yield bytes([index % 251]) * length
        sent += length
        index += 1


def digest(chunks: Iterator[bytes]) -> str:
    hasher = hashlib.sha256()
    for chunk in chunks:
        hasher.update(chunk)
    return hasher.hexdigest()


def read_all(lake: LakeClient, key: str) -> bytes:
    with lake.open_stream(key) as stream:
        return stream.read()


def test_put_stream_shorter_than_a_part_is_one_put(
    small_parts: LakeClient, prefix: str
) -> None:
    key = f"{prefix}small"
    small_parts.put_stream(key, [b"a", b"b", b"c"])
    assert small_parts.get_bytes(key) == b"abc"


def test_put_stream_of_nothing_writes_an_empty_object(
    small_parts: LakeClient, prefix: str
) -> None:
    key = f"{prefix}empty"
    small_parts.put_stream(key, [])
    assert small_parts.get_bytes(key) == b""


def test_put_stream_uploads_parts_and_open_stream_reads_them_back(
    small_parts: LakeClient, prefix: str
) -> None:
    key = f"{prefix}large"
    total = 2 * PART + 123
    small_parts.put_stream(key, blocks(total, size=3 * MIB + 7))
    stored = read_all(small_parts, key)
    assert len(stored) == total
    assert hashlib.sha256(stored).hexdigest() == digest(blocks(total, size=3 * MIB + 7))


def test_put_stream_of_exactly_one_part(small_parts: LakeClient, prefix: str) -> None:
    key = f"{prefix}one-part"
    small_parts.put_stream(key, blocks(PART))
    assert len(read_all(small_parts, key)) == PART


def test_put_stream_never_overwrites(small_parts: LakeClient, prefix: str) -> None:
    key = f"{prefix}taken"
    small_parts.put_stream(key, blocks(PART + 1))
    with pytest.raises(KeyExistsError):
        small_parts.put_stream(key, [b"x" * (PART + 1)])
    with pytest.raises(KeyExistsError):
        small_parts.put_stream(key, [b"short"])
    assert read_all(small_parts, key)[:1] == b"\x00"


def test_failed_stream_leaves_no_object(small_parts: LakeClient, prefix: str) -> None:
    key = f"{prefix}broken"

    def broken() -> Iterator[bytes]:
        yield from blocks(PART + 1)
        raise StreamFailedError

    with pytest.raises(StreamFailedError):
        small_parts.put_stream(key, broken())
    assert not small_parts.exists(key)


def test_open_stream_reads_lines_and_chunks(lake: LakeClient, prefix: str) -> None:
    key = f"{prefix}lines"
    lake.put_bytes(key, b"one\ntwo\nthree")
    with lake.open_stream(key) as stream:
        assert stream.readline() == b"one\n"
        assert stream.read(3) == b"two"
        assert list(stream) == [b"\n", b"three"]


def test_open_stream_of_missing_key_raises(lake: LakeClient, prefix: str) -> None:
    with pytest.raises(KeyNotFoundError):
        lake.open_stream(f"{prefix}missing")


def test_spool_gives_a_seekable_copy() -> None:
    size = 100
    source = io.BufferedReader(io.BytesIO(b"x" * size))
    with spool(source, memory=10) as copy:
        assert copy.seekable()
        assert copy.read(5) == b"xxxxx"
        copy.seek(0, io.SEEK_END)
        assert copy.tell() == size


def test_part_size_below_the_s3_minimum_is_rejected() -> None:
    with pytest.raises(ValueError, match="part_size"):
        LakeClient("b", cast("S3Client", object()), part_size=PART - 1)


def part_etag(number: int) -> str:
    return f'"{hashlib.md5(str(number).encode(), usedforsecurity=False).hexdigest()}"'


class FakeMultipart:
    def __init__(
        self,
        complete_codes: list[str] | None = None,
        open_code: str | None = None,
        stored_etag: str | None = None,
        abort_fails: bool = False,
    ) -> None:
        self.complete_codes = complete_codes or []
        self.open_code = open_code
        self.stored_etag = stored_etag
        self.abort_fails = abort_fails
        self.calls: list[str] = []
        self.sizes: list[int] = []
        self.parts: list[CompletedPartTypeDef] = []

    def create_multipart_upload(self, **_: Any) -> dict[str, str]:
        self.calls.append("create")
        return {"UploadId": "u"}

    def upload_part(self, **kwargs: Any) -> dict[str, str]:
        number = kwargs["PartNumber"]
        self.calls.append(f"part{number}")
        self.sizes.append(len(kwargs["Body"]))
        etag = part_etag(number)
        self.parts.append({"ETag": etag, "PartNumber": number})
        return {"ETag": etag}

    def complete_multipart_upload(self, **_: Any) -> None:
        self.calls.append("complete")
        if self.complete_codes:
            code = self.complete_codes.pop(0)
            raise ClientError({"Error": {"Code": code}}, "Complete")

    def abort_multipart_upload(self, **_: Any) -> None:
        self.calls.append("abort")
        if self.abort_fails:
            raise ClientError({"Error": {"Code": "InternalError"}}, "Abort")

    def head_object(self, **_: Any) -> dict[str, str]:
        self.calls.append("head")
        if self.stored_etag is None:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {"ETag": self.stored_etag}

    def get_object(self, **_: Any) -> dict[str, Any]:
        if self.open_code is not None:
            raise ClientError({"Error": {"Code": self.open_code}}, "GetObject")
        return {"Body": io.BytesIO(b"body")}


def fake_lake(fake: FakeMultipart) -> LakeClient:
    return LakeClient("b", cast("S3Client", fake), part_size=PART)


def test_complete_on_other_content_aborts_and_raises_key_exists() -> None:
    fake = FakeMultipart(["PreconditionFailed"], stored_etag='"0123-2"')
    with pytest.raises(KeyExistsError):
        fake_lake(fake).put_stream("k", blocks(PART * 2))
    assert fake.calls == ["create", "part1", "part2", "complete", "head", "abort"]


def test_complete_on_the_same_parts_is_success() -> None:
    parts: list[CompletedPartTypeDef] = [
        {"ETag": part_etag(number), "PartNumber": number} for number in (1, 2)
    ]
    fake = FakeMultipart(["412"], stored_etag=f'"{multipart_etag(parts)}"')
    fake_lake(fake).put_stream("k", blocks(PART * 2))
    assert fake.calls == ["create", "part1", "part2", "complete", "head", "abort"]


def test_precondition_without_stored_object_reraises() -> None:
    fake = FakeMultipart(["412"])
    with pytest.raises(ClientError):
        fake_lake(fake).put_stream("k", blocks(PART + 1))


def test_complete_conflict_is_retried() -> None:
    fake = FakeMultipart(["409", "ConditionalRequestConflict"])
    fake_lake(fake).put_stream("k", blocks(PART + 1))
    assert fake.calls.count("complete") == CONFLICT_ATTEMPTS - 1
    assert "abort" not in fake.calls


def test_persistent_conflict_resolves_by_etag() -> None:
    fake = FakeMultipart(["409"] * CONFLICT_ATTEMPTS, stored_etag='"0123-2"')
    with pytest.raises(KeyExistsError):
        fake_lake(fake).put_stream("k", blocks(PART + 1))
    assert fake.calls.count("complete") == CONFLICT_ATTEMPTS


def test_other_complete_errors_abort_and_propagate() -> None:
    fake = FakeMultipart(["InternalError"])
    with pytest.raises(ClientError):
        fake_lake(fake).put_stream("k", blocks(PART + 1))
    assert fake.calls == ["create", "part1", "part2", "complete", "abort"]


def test_failed_abort_is_logged_and_the_original_error_raised(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake = FakeMultipart(["InternalError"], abort_fails=True)
    with pytest.raises(ClientError, match="Complete"):
        fake_lake(fake).put_stream("k", blocks(PART + 1))
    assert "could not abort" in caplog.text


def test_one_huge_chunk_is_split_into_parts() -> None:
    fake = FakeMultipart()
    fake_lake(fake).put_stream("k", [b"x" * (3 * PART + 1)])
    assert fake.sizes == [PART, PART, PART, 1]


def test_open_stream_propagates_other_errors() -> None:
    with pytest.raises(ClientError):
        fake_lake(FakeMultipart(open_code="AccessDenied")).open_stream("k")


def test_multipart_etag_matches_minio(small_parts: LakeClient, prefix: str) -> None:
    key = f"{prefix}same"
    small_parts.put_stream(key, blocks(PART + 5))
    small_parts.put_stream(key, blocks(PART + 5))
    assert len(read_all(small_parts, key)) == PART + 5
