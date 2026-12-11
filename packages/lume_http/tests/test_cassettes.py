import importlib
import os
import re
import tomllib
from pathlib import Path
from typing import Any

import pytest
from lume_common.settings import Settings
from lume_http import HttpClient, HttpConfig
from pydantic import SecretStr

vcr: Any = importlib.import_module("vcr")
vcr_errors: Any = importlib.import_module("vcr.errors")
vcr_request: Any = importlib.import_module("vcr.request")
CASSETTES = next(
    parent / "tests" / "cassettes" / "lume_http"
    for parent in Path(__file__).resolve().parents
    if (parent / "tests" / "cassettes" / "lume_http").is_dir()
)
REPO = CASSETTES.parents[2]
REDACTED = "REDACTED"
SECRET_NAME = re.compile(r"(KEY|SECRET|TOKEN|PASSWORD|PASSWD|CREDENTIAL)", re.I)
MIN_SECRET_LENGTH = 6
FILE_ASSIGNMENT = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$")


def env_file_secrets(root: Path) -> set[str]:
    values: set[str] = set()
    for name in (".env", ".env.example"):
        path = root / name
        if not path.is_file():
            continue
        for line in path.read_text().splitlines():
            match = FILE_ASSIGNMENT.match(line)
            if match and SECRET_NAME.search(match.group(1)):
                values.add(match.group(2).strip().strip("'\""))
    return values


def settings_secrets() -> set[str]:
    settings = Settings.load()
    values: set[str] = set()
    for name in type(settings).model_fields:
        value = getattr(settings, name)
        if isinstance(value, SecretStr):
            values.add(value.get_secret_value())
    return values


def environment_secrets() -> set[str]:
    return {value for name, value in os.environ.items() if SECRET_NAME.search(name)}


def secret_values(root: Path) -> set[str]:
    found = env_file_secrets(root) | settings_secrets() | environment_secrets()
    return {value for value in found if len(value) >= MIN_SECRET_LENGTH}


def leaked_secrets(directory: Path, secrets: set[str]) -> list[str]:
    leaks: list[str] = []
    for cassette in sorted(directory.rglob("*.yaml")):
        text = cassette.read_text()
        leaks.extend(
            f"{cassette.name} contains a secret value"
            for secret in secrets
            if secret in text
        )
    return leaks


def test_no_cassette_contains_a_secret_value() -> None:
    assert CASSETTES.is_dir()
    assert list(CASSETTES.glob("*.yaml"))
    assert leaked_secrets(CASSETTES, secret_values(REPO)) == []


def test_secret_scan_catches_a_leaking_cassette(tmp_path: Path) -> None:
    (tmp_path / "leaky.yaml").write_text(
        "headers:\n  x-api-key:\n  - canary-value-123\n"
    )
    assert leaked_secrets(tmp_path, {"canary-value-123"}) == [
        "leaky.yaml contains a secret value"
    ]


def test_secret_scan_ignores_clean_cassettes(tmp_path: Path) -> None:
    (tmp_path / "clean.yaml").write_text("headers:\n  x-api-key:\n  - REDACTED\n")
    assert leaked_secrets(tmp_path, {"canary-value-123"}) == []


def test_secret_scan_reads_secret_like_names_from_env_files(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("LUME_SOME_TOKEN='abcdef123'\nLUME_LEVEL=INFO\n")
    (tmp_path / ".env.example").write_text("export PASSWORD=hunter2hunter2\n")
    found = secret_values(tmp_path)
    assert {"abcdef123", "hunter2hunter2"} <= found
    assert "INFO" not in found


def test_secret_scan_reads_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LUME_UPSTREAM_API_KEY", "env-secret-value")
    monkeypatch.setenv("LUME_SHORT_KEY", "abc")
    found = secret_values(REPO)
    assert "env-secret-value" in found
    assert "abc" not in found


def test_secret_scan_reads_settings_secrets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LUME_LAKE_SECRET_KEY", "lake-secret-value")
    assert "lake-secret-value" in secret_values(REPO)


def test_vcr_config_filters_auth_headers_and_params(
    vcr_config: dict[str, Any], tmp_path: Path
) -> None:
    headers = [name for name, _ in vcr_config["filter_headers"]]
    params = [name for name, _ in vcr_config["filter_query_parameters"]]
    uri = "https://api.example.test/v1/items?page=1&" + "&".join(
        f"{name}=leak-value" for name in params
    )
    request = vcr_request.Request(
        "GET", uri, None, dict.fromkeys(headers, "leak-value")
    )
    response = {
        "status": {"code": 200, "message": "OK"},
        "headers": {"content-type": ["application/json"]},
        "body": {"string": b"{}"},
    }
    path = tmp_path / "recorded.yaml"
    options = {**vcr_config, "record_mode": "all"}
    with vcr.use_cassette(str(path), **options) as cassette:
        cassette.append(request, response)
    text = path.read_text()
    assert "leak-value" not in text
    assert "page=1" in text
    assert text.count(REDACTED) >= len(headers) + len(params)


def test_pytest_defaults_to_no_recording_and_no_network() -> None:
    config = tomllib.loads((REPO / "pyproject.toml").read_text())
    addopts = config["tool"]["pytest"]["ini_options"]["addopts"].split()
    assert "--record-mode=none" in addopts
    assert "--block-network" in addopts


@pytest.mark.vcr
def test_json_through_cassette(make_client: Any) -> None:
    config = HttpConfig(
        base_url="https://api.example.test",
        requests_per_second=1000,
        headers={"X-Api-Key": SecretStr("canary-secret-value")},
        query_params={"api_key": SecretStr("canary-secret-value")},
    )
    with make_client(config) as client:
        body = client.get_json("v1/items", {"page": "1"})
    assert body == {"items": [{"id": 1}, {"id": 2}], "next": 2}


@pytest.mark.vcr
def test_stream_through_cassette(make_client: Any) -> None:
    config = HttpConfig(base_url="https://files.example.test", requests_per_second=1000)
    with make_client(config) as client:
        data = b"".join(client.get_stream("export.csv"))
    assert data == b"id,name\n1,alpha\n2,beta\n"


def test_unrecorded_requests_fail_instead_of_hitting_the_network(
    make_client: Any,
) -> None:
    config = HttpConfig(base_url="https://api.example.test", requests_per_second=1000)
    client: HttpClient = make_client(config)
    with (
        vcr.use_cassette(
            str(CASSETTES / "test_json_through_cassette.yaml"), record_mode="none"
        ),
        pytest.raises(vcr_errors.CannotOverwriteExistingCassetteException),
    ):
        client.get_json("v1/other")
