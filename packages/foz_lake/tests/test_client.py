"""LakeClient tests; the lake fixture needs the MinIO from docker-compose.yml."""

import re
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from typing import TYPE_CHECKING, cast

import pytest
from botocore.awsrequest import AWSRequest
from botocore.exceptions import ClientError
from botocore.httpsession import URLLib3Session
from foz_common.errors import ConfigurationError
from foz_common.settings import Settings
from foz_lake import KeyExistsError, KeyNotFoundError, LakeClient
from foz_lake.client import CONFLICT_ATTEMPTS

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3Client

PAGE_SIZE_PLUS_ONE = 1001
HTTP_OK = 200
FORBIDDEN = re.compile(r"(?i)delete|remove|unlink|rmtree|purge|(^|_)rm($|_)")


def test_client_is_append_only() -> None:
    assert not hasattr(LakeClient, "delete")
    assert [name for name in dir(LakeClient) if FORBIDDEN.search(name)] == []


def test_client_does_not_expose_the_boto_client() -> None:
    public = [name for name in dir(LakeClient) if not name.startswith("_")]
    assert sorted(public) == [
        "exists",
        "from_settings",
        "get_bytes",
        "list",
        "open_stream",
        "put_bytes",
        "put_stream",
        "signed_url",
    ]


def test_put_then_get(lake: LakeClient, prefix: str) -> None:
    lake.put_bytes(f"{prefix}a.bin", b"\x00payload\xff")
    assert lake.get_bytes(f"{prefix}a.bin") == b"\x00payload\xff"


def test_put_on_existing_key_raises_and_keeps_original(
    lake: LakeClient, prefix: str
) -> None:
    key = f"{prefix}a.bin"
    lake.put_bytes(key, b"first")
    with pytest.raises(KeyExistsError):
        lake.put_bytes(key, b"second")
    assert lake.get_bytes(key) == b"first"


def test_get_missing_key_raises(lake: LakeClient, prefix: str) -> None:
    with pytest.raises(KeyNotFoundError):
        lake.get_bytes(f"{prefix}missing")


def test_exists(lake: LakeClient, prefix: str) -> None:
    assert not lake.exists(f"{prefix}a")
    lake.put_bytes(f"{prefix}a", b"x")
    assert lake.exists(f"{prefix}a")


def test_list_by_prefix(lake: LakeClient, prefix: str) -> None:
    keys = [f"{prefix}run/part-0000{i}" for i in range(3)] + [f"{prefix}other"]
    for key in keys:
        lake.put_bytes(key, b"x")
    assert lake.list(f"{prefix}run/") == sorted(keys[:3])
    assert lake.list(prefix) == sorted(keys)
    assert lake.list(f"{prefix}none/") == []


def test_list_paginates_past_one_thousand_keys(lake: LakeClient, prefix: str) -> None:
    for index in range(PAGE_SIZE_PLUS_ONE):
        lake.put_bytes(f"{prefix}{index:05d}", b"")
    assert len(lake.list(prefix)) == PAGE_SIZE_PLUS_ONE


def test_signed_url_downloads_content(lake: LakeClient, prefix: str) -> None:
    lake.put_bytes(f"{prefix}file", b"signed")
    url = lake.signed_url(f"{prefix}file", 60)
    assert url.startswith(("http://", "https://"))
    response = URLLib3Session().send(AWSRequest("GET", url).prepare())
    assert response.status_code == HTTP_OK
    assert response.content == b"signed"


class FakeS3:
    def __init__(self, put_errors: list[str], stored: bytes | None) -> None:
        self.put_errors = put_errors
        self.stored = stored
        self.puts = 0

    def put_object(self, **_: object) -> None:
        self.puts += 1
        if self.put_errors:
            code = self.put_errors.pop(0)
            raise ClientError({"Error": {"Code": code}}, "PutObject")

    def get_object(self, **_: object) -> dict[str, BytesIO]:
        if self.stored is None:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": BytesIO(self.stored)}


def fake_client(fake: FakeS3) -> LakeClient:
    return LakeClient("b", cast("S3Client", fake))


def test_from_settings_requires_credentials() -> None:
    settings = Settings.load(env_file=None).model_copy(update={"lake_access_key": None})
    with pytest.raises(ValueError, match="FOZ_LAKE_ACCESS_KEY"):
        LakeClient.from_settings(settings)


def settings_with(monkeypatch: pytest.MonkeyPatch, endpoint: str | None) -> Settings:
    monkeypatch.setenv("FOZ_LAKE_ACCESS_KEY", "key")
    monkeypatch.setenv("FOZ_LAKE_SECRET_KEY", "secret")
    if endpoint is None:
        monkeypatch.delenv("FOZ_LAKE_ENDPOINT_URL", raising=False)
    else:
        monkeypatch.setenv("FOZ_LAKE_ENDPOINT_URL", endpoint)
    return Settings.load(env_file=None)


@pytest.mark.parametrize(
    "endpoint",
    [
        "localhost:9000",
        "minio",
        "ftp://localhost:9000",
        "http://",
        "http://localhost:not-a-port",
        "http://user:hunter2@",
    ],
)
def test_from_settings_rejects_a_malformed_endpoint_without_echoing_it(
    endpoint: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = settings_with(monkeypatch, endpoint)
    with pytest.raises(ConfigurationError, match="FOZ_LAKE_ENDPOINT_URL") as caught:
        LakeClient.from_settings(settings)
    assert "hunter2" not in str(caught.value)
    assert endpoint not in str(caught.value)


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("FOZ_LAKE_REGION", "us east 1"),
        ("FOZ_LAKE_ENDPOINT_URL", "http://my_minio:9000"),
        ("FOZ_LAKE_ENDPOINT_URL", "http://u:hunter2@my_minio"),
    ],
)
def test_from_settings_turns_what_boto_rejects_into_a_configuration_error(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    settings_with(monkeypatch, None)
    monkeypatch.setenv(variable, value)
    settings = Settings.load(env_file=None)
    with pytest.raises(ConfigurationError, match=variable) as caught:
        LakeClient.from_settings(settings)
    assert value not in str(caught.value)
    assert "hunter2" not in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__


@pytest.mark.parametrize("endpoint", [None, "http://localhost:9000", "https://s3.x"])
def test_from_settings_accepts_a_good_endpoint(
    endpoint: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    settings = settings_with(monkeypatch, endpoint)
    assert isinstance(LakeClient.from_settings(settings), LakeClient)


def test_retried_put_that_already_landed_is_success() -> None:
    fake = FakeS3(["412"], stored=b"data")
    fake_client(fake).put_bytes("k", b"data")
    assert fake.puts == 1


def test_precondition_failed_with_other_content_raises() -> None:
    with pytest.raises(KeyExistsError):
        fake_client(FakeS3(["PreconditionFailed"], stored=b"old")).put_bytes(
            "k", b"new"
        )


def test_precondition_failed_without_stored_object_reraises() -> None:
    with pytest.raises(ClientError):
        fake_client(FakeS3(["412"], stored=None)).put_bytes("k", b"new")


def test_conflict_is_retried_then_succeeds() -> None:
    fake = FakeS3(["409", "ConditionalRequestConflict"], stored=None)
    fake_client(fake).put_bytes("k", b"data")
    assert fake.puts == CONFLICT_ATTEMPTS - 1


def test_persistent_conflict_resolves_by_content() -> None:
    same = FakeS3(["409"] * CONFLICT_ATTEMPTS, stored=b"data")
    fake_client(same).put_bytes("k", b"data")
    assert same.puts == CONFLICT_ATTEMPTS
    other = FakeS3(["409"] * CONFLICT_ATTEMPTS, stored=b"old")
    with pytest.raises(KeyExistsError):
        fake_client(other).put_bytes("k", b"data")


def test_other_errors_propagate() -> None:
    with pytest.raises(ClientError):
        fake_client(FakeS3(["500"], stored=None)).put_bytes("k", b"data")


def test_concurrent_puts_have_one_winner(lake: LakeClient, prefix: str) -> None:
    key = f"{prefix}race"
    payloads = [f"writer-{index}".encode() for index in range(8)]

    def attempt(data: bytes) -> bool:
        try:
            lake.put_bytes(key, data)
        except KeyExistsError:
            return False
        return True

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(attempt, payloads))
    assert outcomes.count(True) == 1
    assert lake.get_bytes(key) == payloads[outcomes.index(True)]
