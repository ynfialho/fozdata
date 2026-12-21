"""The one door to the local services integration tests need.

``require("postgres")``, ``require("valkey")`` and ``require("minio")`` return
the URL of the compose service, or end the test when it cannot be used.
``require("chromium")`` does the same for the browser the page checks drive.

Where a service lives is decided in this order, first match wins:

1. its URL variable (``FOZ_DATABASE_URL``, ``FOZ_VALKEY_URL``,
   ``FOZ_LAKE_ENDPOINT_URL``);
2. its port variable (``FOZ_POSTGRES_PORT``, ``FOZ_VALKEY_PORT``,
   ``FOZ_MINIO_PORT``), the ones docker-compose.yml publishes;
3. the default port written in docker-compose.yml.

Each variable is read from the process environment first, then from the
``.env`` next to docker-compose.yml, the same two places ``docker compose``
reads. A URL and a port variable that disagree fail the test, since one of
them is stale.

A service that is unreachable fails the test. Only ``FOZ_ALLOW_SERVICE_SKIP=1``
turns that failure into a skip, and never when ``CI=true``. A 403 or a clock
skew from the lake is a misconfiguration and always fails. Messages name the
service, the host, the port and the variable, never a credential or a DSN.
"""

import os
import re
import socket
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from http import HTTPStatus
from pathlib import Path
from typing import NoReturn, Protocol
from urllib.parse import quote, urlsplit

import psycopg
import pytest
import redis
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import dotenv_values
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import sync_playwright

REPO = Path(__file__).resolve().parents[2]
COMPOSE_FILE = REPO / "docker-compose.yml"
ENV_FILE = REPO / ".env"
ALLOW_SKIP = "FOZ_ALLOW_SERVICE_SKIP"
LOCAL_HOSTS = frozenset({"localhost", "127.0.0.1", "::1"})
PROBE_TIMEOUT_SECONDS = 1.0
COMPOSE_VARIABLE = re.compile(r"\$\{(FOZ_[A-Z0-9_]+):-([^}]*)\}")
SKEW_CODES = frozenset({"RequestTimeTooSkewed", "RequestExpired"})


class Lake(Protocol):
    def list(self, prefix: str) -> Sequence[str]: ...


@dataclass(frozen=True)
class Service:
    label: str
    url_variable: str
    port_variable: str
    scheme_port: int


@dataclass(frozen=True)
class Endpoint:
    service: str
    label: str
    host: str
    port: int
    url: str
    variable: str
    from_url: bool

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    def fix(self) -> str:
        if self.from_url:
            return f"run docker compose up -d or fix {self.variable}"
        return "run docker compose up -d or set the port in .env"


SERVICES = {
    "postgres": Service("Postgres", "FOZ_DATABASE_URL", "FOZ_POSTGRES_PORT", 5432),
    "valkey": Service("Valkey", "FOZ_VALKEY_URL", "FOZ_VALKEY_PORT", 6379),
    "minio": Service("MinIO", "FOZ_LAKE_ENDPOINT_URL", "FOZ_MINIO_PORT", 80),
}

MAX_PORT = 65535

_probed: dict[tuple[str, int], str | None] = {}
_lake_checked: dict[str, tuple[str, bool] | None] = {}
_chromium: list[str | None] = []


def compose_defaults() -> dict[str, str]:
    return dict(COMPOSE_VARIABLE.findall(COMPOSE_FILE.read_text()))


def variable(name: str) -> str | None:
    value = os.environ.get(name) or dotenv_values(ENV_FILE).get(name)
    return value or None


def compose_value(name: str) -> str:
    return variable(name) or compose_defaults()[name]


def refuse(message: str) -> NoReturn:
    pytest.fail(message, pytrace=False)


def reject(variable_name: str, expected: str) -> NoReturn:
    message = f"{variable_name} is not {expected}"
    raise pytest.fail.Exception(message, pytrace=False) from None


def parse_port(text: str, variable_name: str) -> int:
    try:
        port = int(text)
    except ValueError:
        reject(variable_name, "a port number")
    if not 0 < port <= MAX_PORT:
        reject(variable_name, "a port number")
    return port


def unavailable(message: str) -> NoReturn:
    if os.environ.get("CI") != "true" and os.environ.get(ALLOW_SKIP) == "1":
        pytest.skip(message)
    refuse(message)


def default_url(service: str, port: int) -> str:
    if service == "postgres":
        user = quote(compose_value("FOZ_POSTGRES_USER"), safe="")
        password = quote(compose_value("FOZ_POSTGRES_PASSWORD"), safe="")
        database = quote(compose_value("FOZ_POSTGRES_DB"), safe="")
        return f"postgresql://{user}:{password}@localhost:{port}/{database}"
    if service == "valkey":
        return f"redis://localhost:{port}/0"
    return f"http://localhost:{port}"


def endpoint(service: str) -> Endpoint:
    spec = SERVICES[service]
    port_value = variable(spec.port_variable)
    configured = parse_port(
        port_value or compose_defaults()[spec.port_variable], spec.port_variable
    )
    url = variable(spec.url_variable)
    if url is None:
        port = configured
        return Endpoint(
            service,
            spec.label,
            "localhost",
            port,
            default_url(service, port),
            spec.port_variable,
            from_url=False,
        )
    try:
        parts = urlsplit(url)
        host = parts.hostname or ""
        port = parts.port or spec.scheme_port
    except ValueError:
        reject(spec.url_variable, "a valid URL")
    if host not in LOCAL_HOSTS:
        refuse(
            f"{spec.label} tests only run against a local service, not {host} "
            f"({spec.url_variable})"
        )
    if port_value is not None and configured != port:
        refuse(
            f"{spec.url_variable} points at {host}:{port} but "
            f"{spec.port_variable} is {port_value}, the port docker compose "
            f"publishes; make them agree or drop one"
        )
    return Endpoint(
        service, spec.label, host, port, url, spec.url_variable, from_url=True
    )


def probe_postgres(url: str) -> None:
    psycopg.connect(url, connect_timeout=2).close()


def probe_valkey(url: str) -> None:
    client = redis.from_url(url, socket_connect_timeout=2, socket_timeout=2, protocol=2)
    try:
        client.get("foz:ping")
    finally:
        client.close()


PROTOCOL_PROBES: dict[str, Callable[[str], None]] = {
    "postgres": probe_postgres,
    "valkey": probe_valkey,
}


def reachable(target: Endpoint) -> str | None:
    key = (target.host, target.port)
    if key not in _probed:
        _probed[key] = unusable(target)
    return _probed[key]


def unusable(target: Endpoint) -> str | None:
    try:
        socket.create_connection(
            (target.host, target.port), timeout=PROBE_TIMEOUT_SECONDS
        ).close()
    except OSError:
        return (
            f"{target.label} unreachable at {target.address} "
            f"({target.variable}); {target.fix()}"
        )
    probe = PROTOCOL_PROBES.get(target.service)
    if probe is None:
        return None
    try:
        probe(target.url)
    except (psycopg.Error, redis.RedisError, ValueError, OSError) as error:
        return (
            f"{target.label} at {target.address} accepts connections but is not "
            f"usable ({type(error).__name__}, {target.variable}); it may still be "
            f"starting, or another process holds the port; {target.fix()}"
        )
    return None


def chromium_missing() -> str | None:
    if not _chromium:
        with sync_playwright() as playwright:
            try:
                playwright.chromium.launch().close()
            except PlaywrightError:
                _chromium.append(
                    "Chromium is not installed; "
                    "run `uv run playwright install chromium`"
                )
            else:
                _chromium.append(None)
    return _chromium[0]


def require(service: str) -> str:
    """Return the URL of a local service, or fail (or skip) naming the cause."""
    if service == "chromium":
        reason = chromium_missing()
        if reason:
            unavailable(reason)
        return service
    target = endpoint(service)
    reason = reachable(target)
    if reason:
        unavailable(reason)
    return target.url


def lake_environment() -> dict[str, str]:
    """Return the FOZ_LAKE_* variables that reach the compose MinIO."""
    return {
        "FOZ_LAKE_ENDPOINT_URL": require("minio"),
        "FOZ_LAKE_BUCKET": compose_value("FOZ_LAKE_BUCKET"),
        "FOZ_LAKE_ACCESS_KEY": compose_value("FOZ_LAKE_ACCESS_KEY"),
        "FOZ_LAKE_SECRET_KEY": compose_value("FOZ_LAKE_SECRET_KEY"),
    }


def lake_problem(error: Exception, target: Endpoint) -> str:
    """Name the cause of a failed lake request."""
    if isinstance(error, ClientError):
        code = str(error.response.get("Error", {}).get("Code", ""))
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if code in SKEW_CODES:
            return (
                f"{target.label} at {target.address} rejected the request: clock "
                f"skew between this machine and the container ({code}); restart "
                f"Docker so its clock resyncs, then rerun"
            )
        if status == HTTPStatus.FORBIDDEN:
            return (
                f"{target.label} at {target.address} answered 403 ({code}): "
                f"stale credentials in FOZ_LAKE_ACCESS_KEY or FOZ_LAKE_SECRET_KEY, "
                f"or another service on that port; check {target.variable} and "
                f"FOZ_MINIO_PORT against docker-compose.yml"
            )
        return f"{target.label} at {target.address} answered {status} ({code})"
    return (
        f"{target.label} unreachable at {target.address} ({target.variable}); "
        f"{target.fix()}"
    )


def check_lake(client: Lake) -> None:
    """Make one signed request to the lake; fail with the cause if it is refused."""
    target = endpoint("minio")
    if target.url not in _lake_checked:
        try:
            client.list("healthcheck")
        except ClientError as error:
            _lake_checked[target.url] = (lake_problem(error, target), False)
        except BotoCoreError as error:
            _lake_checked[target.url] = (lake_problem(error, target), True)
        else:
            _lake_checked[target.url] = None
    found = _lake_checked[target.url]
    if found is None:
        return
    message, may_skip = found
    if may_skip:
        unavailable(message)
    refuse(message)
