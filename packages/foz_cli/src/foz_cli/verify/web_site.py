"""The site the ``page`` executor opens: the portal over this repository's API.

It starts the API with uvicorn and the built portal (``web/``) with
``next start``, each on a free local port, and gives the portal a key of the
pro plan, the one the real portal holds, plus the sanctions flag on. The
portal's single user is ``FOZ_VERIFY_PORTAL_USER`` with the password
``FOZ_VERIFY_PORTAL_PASSWORD``; either one missing gets a value made for the
run, and the portal receives only the password's hash and a fresh session
secret. On exit
both processes are stopped, the key is revoked and the run's Redis keys are
deleted. ``web/`` must be built first: ``pnpm --dir web build``.
"""

import asyncio
import base64
import hashlib
import os
import secrets
import shutil
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Generator, Mapping
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

import asyncpg
from foz_api.core.auth import create_key
from foz_api.migrations import migrate
from foz_api.settings import ApiSettings
from foz_common.errors import FozError
from foz_common.settings import Settings
from redis.asyncio import from_url

ACCOUNT = "foz-verify-portal"
PLAN = "pro"
WEB_DIR = Path("web")
BUILD_MARKER = Path(".next") / "BUILD_ID"
ISR_SUFFIXES = (".html", ".rsc", ".meta")
HOST = "127.0.0.1"
CONNECT_TIMEOUT_SECONDS = 2.0
START_TIMEOUT_SECONDS = 60.0
POLL_SECONDS = 0.25
STOP_TIMEOUT_SECONDS = 10.0
CREDENTIAL_ENVS = ("FOZ_VERIFY_PORTAL_USER", "FOZ_VERIFY_PORTAL_PASSWORD")
MADE_UP_BYTES = 24
DEFAULT_USER = "foz-verify"
HASH_SCHEME = "pbkdf2_sha256"
HASH_ITERATIONS = 210_000
SALT_BYTES = 16
SECRET_BYTES = 48
DELETE_PREFIX = """
local keys = redis.call('KEYS', ARGV[1])
for _, key in ipairs(keys) do redis.call('DEL', key) end
return #keys
"""


class SiteError(FozError, RuntimeError):
    """The site could not be started."""


@dataclass(frozen=True)
class Site:
    """A running portal and the user that signs in to it."""

    base_url: str
    credentials: tuple[str, str] | None = None


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def password_hash(password: str, salt: bytes | None = None) -> str:
    """Return the portal's self-describing PBKDF2-SHA256 hash of a password."""
    salt = secrets.token_bytes(SALT_BYTES) if salt is None else salt
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, HASH_ITERATIONS)
    return f"{HASH_SCHEME}${HASH_ITERATIONS}${_b64(salt)}${_b64(digest)}"


def verify_credentials(environ: Mapping[str, str]) -> tuple[str, str]:
    """Return the verify user and password, making up what the environment lacks."""
    user_env, password_env = CREDENTIAL_ENVS
    user = environ.get(user_env) or DEFAULT_USER
    password = environ.get(password_env) or secrets.token_urlsafe(MADE_UP_BYTES)
    return user, password


def auth_env(credentials: tuple[str, str]) -> dict[str, str]:
    """Return the portal variables that admit exactly these credentials."""
    user, password = credentials
    return {
        "FOZ_PORTAL_AUTH_USER": user,
        "FOZ_PORTAL_AUTH_PASSWORD_HASH": password_hash(password),
        "FOZ_PORTAL_SESSION_SECRET": secrets.token_urlsafe(SECRET_BYTES),
    }


def find_web_dir(start: Path) -> Path:
    """Return the ``web`` folder of the nearest ancestor of start that has one."""
    for folder in (start, *start.parents):
        candidate = folder / WEB_DIR
        if (candidate / "package.json").is_file():
            return candidate
    msg = f"no {WEB_DIR}/ folder above {start}"
    raise SiteError(msg)


def free_ports(count: int) -> list[int]:
    """Return distinct local TCP ports nobody listens on.

    The probe sockets stay open until every port is chosen, so no two match.
    """
    with ExitStack() as stack:
        probes = [stack.enter_context(closing(socket.socket())) for _ in range(count)]
        for probe in probes:
            probe.bind((HOST, 0))
        return [int(probe.getsockname()[1]) for probe in probes]


def listening(port: int) -> bool:
    """Return whether something accepts connections on a local port.

    uvicorn binds its socket after the application's startup, and ``next
    start`` after loading the build, so an open port means the server is ready.
    """
    try:
        with socket.create_connection((HOST, port), timeout=CONNECT_TIMEOUT_SECONDS):
            return True
    except OSError:
        return False


def wait_until_up(port: int, process: subprocess.Popen[bytes]) -> None:
    """Poll a local port until it accepts connections; fail if the process exits."""
    deadline = time.monotonic() + START_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if process.poll() is not None:
            msg = f"port {port}: the server exited with code {process.returncode}"
            raise SiteError(msg)
        if listening(port):
            return
        time.sleep(POLL_SECONDS)
    msg = f"port {port} did not open within {START_TIMEOUT_SECONDS:.0f} s"
    raise SiteError(msg)


def stop(process: subprocess.Popen[bytes]) -> None:
    """Terminate a process we started, killing it if it ignores the request."""
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(STOP_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def clear_isr_cache(web: Path) -> None:
    """Delete cached fetches and pages of earlier runs, so data is read afresh."""
    shutil.rmtree(web / ".next" / "cache" / "fetch-cache", ignore_errors=True)
    for suffix in ISR_SUFFIXES:
        for cached in (web / ".next" / "server" / "app").glob(f"*/*{suffix}"):
            cached.unlink()


async def _issue_key(dsn: str) -> tuple[str, int]:
    connection = await asyncpg.connect(dsn)
    try:
        await migrate(connection)
        issued = await create_key(connection, ACCOUNT, PLAN, "test")
    finally:
        await connection.close()
    return issued.key, issued.key_id


async def _cleanup(dsn: str, key_id: int, valkey_url: str, prefix: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            "UPDATE billing.api_keys SET revoked_at = now() WHERE id = $1", key_id
        )
    finally:
        await connection.close()
    redis = from_url(valkey_url)
    try:
        await redis.register_script(DELETE_PREFIX)(args=[f"{prefix}*"])
    finally:
        await redis.aclose()


@contextmanager
def portal() -> Generator[Site]:
    """Yield the built portal, served over this repository's API."""
    web = find_web_dir(Path.cwd())
    if not (web / BUILD_MARKER).is_file():
        msg = f"{web} is not built; run `pnpm --dir {web} build`"
        raise SiteError(msg)
    pnpm = shutil.which("pnpm")
    if pnpm is None:
        msg = "pnpm is not installed"
        raise SiteError(msg)
    settings = Settings.load()
    api_settings = ApiSettings.load()
    prefix = f"{api_settings.redis_prefix}verify-web:{uuid.uuid4().hex[:12]}:"
    key, key_id = asyncio.run(_issue_key(settings.database_url))
    processes: list[subprocess.Popen[bytes]] = []
    try:
        api_port, web_port = free_ports(2)
        api_url = f"http://{HOST}:{api_port}"
        api_env = {
            **os.environ,
            "FOZ_API_REDIS_PREFIX": prefix,
            "FOZ_API_SYNC_LAG_SECONDS": "0",
        }
        api = subprocess.Popen(  # noqa: S603
            [
                sys.executable,
                "-m",
                "uvicorn",
                "foz_api.http.server:create_app_from_settings",
                "--factory",
                "--host",
                HOST,
                "--port",
                str(api_port),
                "--log-level",
                "warning",
            ],
            env=api_env,
        )
        processes.append(api)
        wait_until_up(api_port, api)
        clear_isr_cache(web)
        site_url = f"http://{HOST}:{web_port}"
        credentials = verify_credentials(os.environ)
        web_env = {
            **os.environ,
            **auth_env(credentials),
            "FOZ_PORTAL_API_URL": api_url,
            "FOZ_PORTAL_API_KEY": key,
            "FOZ_PORTAL_SHOW_SANCTIONS": "1",
            "FOZ_PORTAL_SITE_URL": site_url,
            "NEXT_TELEMETRY_DISABLED": "1",
        }
        site = subprocess.Popen(  # noqa: S603
            [
                pnpm,
                "exec",
                "next",
                "start",
                "--hostname",
                HOST,
                "--port",
                str(web_port),
            ],
            cwd=web,
            env=web_env,
        )
        processes.append(site)
        wait_until_up(web_port, site)
        yield Site(site_url, credentials)
    finally:
        for process in reversed(processes):
            stop(process)
        asyncio.run(
            _cleanup(settings.database_url, key_id, settings.valkey_url, prefix)
        )
