"""The service helper fails with a named cause instead of skipping."""

import socket
from collections.abc import Iterator
from pathlib import Path

import pytest
import services
from botocore.exceptions import ClientError, EndpointConnectionError

VARIABLES = (
    "CI",
    services.ALLOW_SKIP,
    "FOZ_DATABASE_URL",
    "FOZ_POSTGRES_PORT",
    "FOZ_POSTGRES_USER",
    "FOZ_POSTGRES_PASSWORD",
    "FOZ_POSTGRES_DB",
    "FOZ_VALKEY_URL",
    "FOZ_VALKEY_PORT",
    "FOZ_LAKE_ENDPOINT_URL",
    "FOZ_MINIO_PORT",
)
FAILED = pytest.fail.Exception
SKIPPED = pytest.skip.Exception


@pytest.fixture(autouse=True)
def clean(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name in VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(services, "ENV_FILE", tmp_path / ".env")
    monkeypatch.setattr(services, "_probed", {})
    monkeypatch.setattr(services, "_lake_checked", {})
    monkeypatch.setattr(services, "_chromium", [])


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@pytest.fixture
def listening() -> Iterator[int]:
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen()
        yield int(server.getsockname()[1])


def write_env(text: str) -> None:
    services.ENV_FILE.write_text(text)


def test_defaults_come_from_docker_compose() -> None:
    compose = services.COMPOSE_FILE.read_text()
    for name, default in (
        ("FOZ_POSTGRES_PORT", "5432"),
        ("FOZ_VALKEY_PORT", "6379"),
        ("FOZ_MINIO_PORT", "9000"),
    ):
        assert f"${{{name}:-{default}}}" in compose
        assert services.compose_defaults()[name] == default
    addresses = [services.endpoint(name).address for name in services.SERVICES]
    assert addresses == ["localhost:5432", "localhost:6379", "localhost:9000"]


def test_every_service_port_variable_is_published_by_compose() -> None:
    defaults = services.compose_defaults()
    assert all(spec.port_variable in defaults for spec in services.SERVICES.values())


def test_the_port_variable_beats_the_compose_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_POSTGRES_PORT", "5433")
    target = services.endpoint("postgres")
    assert (target.host, target.port) == ("localhost", 5433)
    assert target.url.startswith("postgresql://")
    assert target.url.endswith("@localhost:5433/fozdata")


def test_the_dotenv_file_is_read_like_docker_compose(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_env("FOZ_VALKEY_PORT=6380\n")
    assert services.endpoint("valkey").url == "redis://localhost:6380/0"


def test_the_environment_beats_the_dotenv_file(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_env("FOZ_MINIO_PORT=9100\n")
    monkeypatch.setenv("FOZ_MINIO_PORT", "9200")
    assert services.endpoint("minio").url == "http://localhost:9200"


def test_an_explicit_url_beats_the_port_variable_and_the_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_LAKE_ENDPOINT_URL", "http://127.0.0.1:9100")
    target = services.endpoint("minio")
    assert (target.host, target.port, target.variable) == (
        "127.0.0.1",
        9100,
        "FOZ_LAKE_ENDPOINT_URL",
    )


def test_a_url_in_the_dotenv_file_counts_as_explicit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    write_env("FOZ_VALKEY_URL=redis://localhost:6390/1\n")
    assert services.endpoint("valkey").address == "localhost:6390"


def test_a_url_and_a_port_variable_that_disagree_fail_naming_both(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_DATABASE_URL", "postgresql://u:secret@localhost:5432/d")
    monkeypatch.setenv("FOZ_POSTGRES_PORT", "5433")
    with pytest.raises(FAILED) as caught:
        services.require("postgres")
    message = str(caught.value)
    assert "FOZ_DATABASE_URL" in message
    assert "FOZ_POSTGRES_PORT is 5433" in message
    assert "5432" in message
    assert "secret" not in message


def test_a_url_and_a_port_variable_that_agree_are_fine(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_VALKEY_URL", "redis://localhost:6380/0")
    monkeypatch.setenv("FOZ_VALKEY_PORT", "6380")
    assert services.endpoint("valkey").address == "localhost:6380"


def test_a_remote_host_always_fails_without_printing_the_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(services.ALLOW_SKIP, "1")
    monkeypatch.setenv("FOZ_DATABASE_URL", "postgresql://u:secret@db.example:5432/d")
    with pytest.raises(FAILED) as caught:
        services.require("postgres")
    assert str(caught.value) == (
        "Postgres tests only run against a local service, not db.example "
        "(FOZ_DATABASE_URL)"
    )


def test_an_unreachable_service_fails_with_the_named_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = free_port()
    monkeypatch.setenv("FOZ_POSTGRES_PORT", str(port))
    with pytest.raises(FAILED) as caught:
        services.require("postgres")
    assert str(caught.value) == (
        f"Postgres unreachable at localhost:{port} (FOZ_POSTGRES_PORT); "
        "run docker compose up -d or set the port in .env"
    )


def test_an_unreachable_url_names_its_variable_and_hides_the_dsn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    port = free_port()
    monkeypatch.setenv("FOZ_DATABASE_URL", f"postgresql://u:secret@localhost:{port}/d")
    with pytest.raises(FAILED) as caught:
        services.require("postgres")
    message = str(caught.value)
    assert f"Postgres unreachable at localhost:{port} (FOZ_DATABASE_URL)" in message
    assert "fix FOZ_DATABASE_URL" in message
    assert "secret" not in message
    assert "postgresql://" not in message


def test_a_reachable_service_returns_its_url(
    monkeypatch: pytest.MonkeyPatch, listening: int
) -> None:
    monkeypatch.setenv("FOZ_VALKEY_PORT", str(listening))
    assert services.require("valkey") == f"redis://localhost:{listening}/0"


@pytest.mark.parametrize("value", [None, "", "0", "true", "yes"])
def test_only_the_variable_set_to_one_turns_the_failure_into_a_skip(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    monkeypatch.setenv("FOZ_VALKEY_PORT", str(free_port()))
    if value is not None:
        monkeypatch.setenv(services.ALLOW_SKIP, value)
    with pytest.raises(FAILED):
        services.require("valkey")


def test_the_variable_set_to_one_skips_outside_ci(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_VALKEY_PORT", str(free_port()))
    monkeypatch.setenv(services.ALLOW_SKIP, "1")
    with pytest.raises(SKIPPED, match="Valkey unreachable at localhost"):
        services.require("valkey")


def test_in_ci_the_variable_never_skips(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_VALKEY_PORT", str(free_port()))
    monkeypatch.setenv(services.ALLOW_SKIP, "1")
    monkeypatch.setenv("CI", "true")
    with pytest.raises(FAILED, match="Valkey unreachable at localhost"):
        services.require("valkey")


def test_the_probe_runs_once_per_address(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, int]] = []
    real = socket.create_connection

    def counting(address: tuple[str, int], timeout: float) -> socket.socket:
        calls.append(address)
        return real(address, timeout)

    monkeypatch.setattr(socket, "create_connection", counting)
    monkeypatch.setenv("FOZ_VALKEY_PORT", str(free_port()))
    for _ in range(50):
        with pytest.raises(FAILED):
            services.require("valkey")
    assert len(calls) == 1


def test_a_missing_browser_fails_and_a_present_one_passes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(services, "_chromium", ["Chromium is not installed; fix it"])
    with pytest.raises(FAILED, match="Chromium is not installed"):
        services.require("chromium")
    monkeypatch.setattr(services, "_chromium", [None])
    assert services.require("chromium") == "chromium"


def client_error(code: str, status: int) -> ClientError:
    response = {
        "Error": {"Code": code, "Message": "secret-detail"},
        "ResponseMetadata": {"HTTPStatusCode": status},
    }
    return ClientError(response, "HeadObject")  # type: ignore[arg-type]


class FakeLake:
    def __init__(self, error: Exception | None) -> None:
        self.error = error
        self.calls = 0

    def exists(self, key: str) -> bool:
        self.calls += 1
        if self.error is not None:
            raise self.error
        return False


def test_a_403_fails_naming_the_credentials_and_the_port() -> None:
    with pytest.raises(FAILED) as caught:
        services.check_lake(FakeLake(client_error("AccessDenied", 403)))
    message = str(caught.value)
    assert "MinIO at localhost:9000 answered 403 (AccessDenied)" in message
    assert "FOZ_LAKE_ACCESS_KEY" in message
    assert "FOZ_MINIO_PORT" in message
    assert "secret-detail" not in message


def test_a_clock_skew_fails_naming_the_clock() -> None:
    with pytest.raises(FAILED) as caught:
        services.check_lake(FakeLake(client_error("RequestTimeTooSkewed", 403)))
    message = str(caught.value)
    assert "clock skew" in message
    assert "RequestTimeTooSkewed" in message
    assert "answered 403" not in message


def test_a_403_and_a_skew_fail_even_when_skipping_is_allowed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(services.ALLOW_SKIP, "1")
    for code in ("AccessDenied", "RequestTimeTooSkewed"):
        monkeypatch.setattr(services, "_lake_checked", {})
        with pytest.raises(FAILED):
            services.check_lake(FakeLake(client_error(code, 403)))


def test_another_lake_status_is_named() -> None:
    with pytest.raises(FAILED, match=r"answered 500 \(InternalError\)"):
        services.check_lake(FakeLake(client_error("InternalError", 500)))


def test_a_lake_that_is_down_fails_or_skips_like_any_service(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    down = EndpointConnectionError(endpoint_url="http://localhost:9000")
    with pytest.raises(FAILED, match=r"MinIO unreachable at localhost:9000"):
        services.check_lake(FakeLake(down))
    monkeypatch.setenv(services.ALLOW_SKIP, "1")
    monkeypatch.setattr(services, "_lake_checked", {})
    with pytest.raises(SKIPPED, match=r"\(FOZ_MINIO_PORT\)"):
        services.check_lake(FakeLake(down))


def test_a_healthy_lake_is_asked_once() -> None:
    lake = FakeLake(None)
    for _ in range(20):
        services.check_lake(lake)
    assert lake.calls == 1


def test_a_refused_lake_keeps_failing_without_asking_again() -> None:
    lake = FakeLake(client_error("AccessDenied", 403))
    for _ in range(3):
        with pytest.raises(FAILED, match="answered 403"):
            services.check_lake(lake)
    assert lake.calls == 1
