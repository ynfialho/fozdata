"""A 1 GiB file goes from a file dataset to MinIO and back in bounded memory.

The bytes are generated on the fly, never committed. The test uses its own
bucket and empties it afterwards with raw boto3, because the lake client
cannot delete. It is marked ``performance``: it moves 2 GiB through the local
MinIO, which takes tens of seconds.
"""

import hashlib
import tracemalloc
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date
from typing import IO, TYPE_CHECKING, Any

import boto3
import pytest
from fake_source import FakeSource
from fake_source.clock import FakeClock
from fake_source.lake import connect_minio, minio_settings
from lume_common.settings import Settings
from lume_ingest.contract import HttpClient, HttpConfig, Partition, RawFormat
from lume_ingest.manifest import ManifestStore
from lume_ingest.runner import Runner, RunnerConfig
from lume_lake import LakeClient

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client
    from mypy_boto3_s3.type_defs import ObjectIdentifierTypeDef

MIB = 1 << 20
SIZE = 1024 * MIB
PEAK_LIMIT = 200 * MIB
DAY = date(2026, 12, 1)


@dataclass
class LargeFile:
    """A file dataset whose download is ``size`` bytes in 1 MiB chunks."""

    size: int
    name: str = "large"
    schema_version: int = 1
    raw_format: RawFormat = "file"
    depends_on: tuple[str, ...] = ()
    lookback_days: int = 0
    http_config: HttpConfig | None = None
    digest: Any = field(default_factory=hashlib.sha256)

    def partitions(
        self, since: date, until: date, today: date | None = None
    ) -> list[Partition]:
        return [Partition("fake", self.name, since.isoformat())]

    def fetch(self, partition: Partition, http: HttpClient, upstream: object) -> Any:
        raise NotImplementedError

    def download(self, partition: Partition, http: HttpClient) -> Iterator[bytes]:
        for index in range(self.size // MIB):
            chunk = bytes([index % 251]) * MIB
            self.digest.update(chunk)
            yield chunk

    def parse(self, raw: IO[bytes]) -> Iterator[dict[str, Any]]:
        raise NotImplementedError


def raw_s3(settings: Settings) -> "S3Client":
    secret = settings.lake_secret_key
    assert secret is not None
    return boto3.client(
        "s3",
        endpoint_url=settings.lake_endpoint_url,
        region_name=settings.lake_region,
        aws_access_key_id=settings.lake_access_key,
        aws_secret_access_key=secret.get_secret_value(),
    )


@pytest.fixture
def own_bucket() -> Iterator[LakeClient]:
    with pytest.MonkeyPatch.context() as patch:
        settings = minio_settings(patch)
    connect_minio(settings)
    name = f"lumescope-test-large-{uuid.uuid4().hex[:12]}"
    s3 = raw_s3(settings)
    s3.create_bucket(Bucket=name)
    try:
        yield LakeClient.from_settings(
            settings.model_copy(update={"lake_bucket": name})
        )
    finally:
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=name):
            keys: list[ObjectIdentifierTypeDef] = [
                {"Key": key}
                for item in page.get("Contents", [])
                if (key := item.get("Key")) is not None
            ]
            if keys:
                s3.delete_objects(Bucket=name, Delete={"Objects": keys})
        s3.delete_bucket(Bucket=name)


@pytest.mark.performance
def test_one_gib_file_streams_with_bounded_memory(own_bucket: LakeClient) -> None:
    dataset = LargeFile(SIZE)
    source = FakeSource("fake", (dataset,))
    clock = FakeClock()
    config = RunnerConfig(
        now=clock.now, monotonic=clock.monotonic, random_bits=clock.random_bits
    )
    tracemalloc.start()
    try:
        tracemalloc.reset_peak()
        (result,) = Runner(own_bucket, config).run(source, None, DAY, DAY)
        _, upload_peak = tracemalloc.get_traced_memory()

        assert result.status == "complete", result.error
        manifest = ManifestStore(own_bucket).latest(result.partition, 1)
        assert manifest is not None
        (key,) = manifest.files
        tracemalloc.reset_peak()
        stored = hashlib.sha256()
        size = 0
        with own_bucket.open_stream(key) as stream:
            while chunk := stream.read(MIB):
                stored.update(chunk)
                size += len(chunk)
        _, read_peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert size == SIZE
    assert stored.hexdigest() == dataset.digest.hexdigest()
    assert upload_peak < PEAK_LIMIT, f"upload peak {upload_peak / MIB:.1f} MiB"
    assert read_peak < PEAK_LIMIT, f"read peak {read_peak / MIB:.1f} MiB"
