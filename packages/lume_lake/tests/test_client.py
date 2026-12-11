"""LakeClient tests; the lake fixture needs the MinIO from docker-compose.yml."""

import re

import pytest
from botocore.awsrequest import AWSRequest
from botocore.httpsession import URLLib3Session
from lume_lake import KeyExistsError, KeyNotFoundError, LakeClient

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
        "put_bytes",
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
