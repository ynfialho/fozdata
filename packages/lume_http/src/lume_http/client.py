"""Rate-limited, retrying GET client built on httpx."""

import random
import time
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from types import TracebackType
from typing import Any, Self

import httpx
from lume_common.logging import get_logger

from lume_http.config import HttpConfig, reveal
from lume_http.errors import HttpDecodeError, HttpGiveUpError, HttpStatusError

METHOD = "GET"
SLASH = "/"
USER_AGENT_HEADER = "User-Agent"
RETRY_AFTER_HEADER = "Retry-After"
MAX_BACKOFF_S = 60.0
TOO_MANY_REQUESTS = 429
SERVER_ERROR_FLOOR = 500
SUCCESS_FLOOR = 200
SUCCESS_CEILING = 300

logger = get_logger(__name__)

Send = Callable[[httpx.Request], httpx.Response]


@dataclass(frozen=True)
class Failure:
    """A retryable attempt that did not produce a usable response."""

    status: int | None
    retry_after: float | None


def backoff_delay(retry: int, jitter: float) -> float:
    """Return the wait before 0-based retry ``retry``: min(60, 2**retry) + jitter."""
    return min(MAX_BACKOFF_S, float(2**retry)) + jitter


def parse_retry_after(value: str | None, now: datetime) -> float | None:
    """Return the seconds a Retry-After header asks for, or None if unusable."""
    if value is None:
        return None
    text = value.strip()
    if text.isascii() and text.isdigit():
        return float(text)
    try:
        moment = parsedate_to_datetime(text)
    except (TypeError, ValueError):
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return max(0.0, (moment - now).total_seconds())


def is_retryable_status(status: int) -> bool:
    """Return True for 429 and every 5xx."""
    return status == TOO_MANY_REQUESTS or status >= SERVER_ERROR_FLOOR


class RateLimiter:
    """Spaces request starts at least ``1 / requests_per_second`` apart."""

    def __init__(
        self,
        requests_per_second: float,
        *,
        clock: Callable[[], float],
        sleep: Callable[[float], None],
    ) -> None:
        self._interval = 1.0 / requests_per_second
        self._clock = clock
        self._sleep = sleep
        self._next_start: float | None = None

    def wait(self) -> None:
        """Block until the next request may start."""
        now = self._clock()
        if self._next_start is not None and now < self._next_start:
            self._sleep(self._next_start - now)
            now = self._next_start
        self._next_start = now + self._interval


class HttpClient:
    """GET-only client for one upstream host. Not shared between threads."""

    def __init__(
        self,
        config: HttpConfig,
        *,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        jitter: Callable[[], float] = random.random,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._config = config
        self._sleep = sleep
        self._jitter = jitter
        self._now = now
        self._limiter = RateLimiter(
            config.requests_per_second, clock=clock, sleep=sleep
        )
        self._http = httpx.Client(
            timeout=config.timeout_s,
            follow_redirects=True,
            headers={
                USER_AGENT_HEADER: config.user_agent,
                **{name: reveal(value) for name, value in config.headers.items()},
            },
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Release the underlying connection pool."""
        self._http.close()

    def get_json(self, path: str, params: Mapping[str, str] | None = None) -> Any:
        """GET ``path`` and return the decoded JSON body."""
        response = self._send(path, params, self._http.send)
        try:
            return response.json()
        except ValueError as error:
            raise HttpDecodeError(url=self._display_url(response.url)) from error
        finally:
            response.close()

    def get_stream(
        self, path: str, params: Mapping[str, str] | None = None
    ) -> Iterator[bytes]:
        """GET ``path`` and yield the body in chunks.

        Retries cover only the request up to the response headers; a failure
        while reading the body is raised as is, because chunks already yielded
        cannot be taken back.
        """
        response = self._send(
            path, params, lambda request: self._http.send(request, stream=True)
        )
        try:
            yield from response.iter_bytes()
        finally:
            response.close()

    def _url(self, path: str) -> str:
        return f"{self._config.base_url.rstrip(SLASH)}/{path.lstrip(SLASH)}"

    def _query(self, params: Mapping[str, str] | None) -> dict[str, str]:
        merged = {name: reveal(v) for name, v in self._config.query_params.items()}
        merged.update(params or {})
        return merged

    @staticmethod
    def _display_url(url: httpx.URL) -> str:
        return str(url.copy_with(query=None, fragment=None))

    def _send(
        self, path: str, params: Mapping[str, str] | None, send: Send
    ) -> httpx.Response:
        request = self._http.build_request(
            METHOD, self._url(path), params=self._query(params)
        )
        display = self._display_url(request.url)
        for retry in range(self._config.max_retries):
            outcome = self._attempt(request, display, send)
            if isinstance(outcome, httpx.Response):
                return outcome
            self._sleep(self._retry_delay(retry, outcome.retry_after))
        outcome = self._attempt(request, display, send)
        if isinstance(outcome, httpx.Response):
            return outcome
        raise HttpGiveUpError(
            url=display,
            attempts=self._config.max_retries + 1,
            last_status=outcome.status,
        )

    def _attempt(
        self, request: httpx.Request, display: str, send: Send
    ) -> httpx.Response | Failure:
        self._limiter.wait()
        try:
            response = send(request)
        except httpx.TransportError as error:
            logger.warning("%s %s failed: %s", METHOD, display, type(error).__name__)
            return Failure(status=None, retry_after=None)
        status = response.status_code
        if SUCCESS_FLOOR <= status < SUCCESS_CEILING:
            return response
        response.close()
        if not is_retryable_status(status):
            raise HttpStatusError(url=display, status=status)
        logger.warning("%s %s returned HTTP %d", METHOD, display, status)
        return Failure(
            status=status,
            retry_after=parse_retry_after(
                response.headers.get(RETRY_AFTER_HEADER), self._now()
            ),
        )

    def _retry_delay(self, retry: int, retry_after: float | None) -> float:
        if retry_after is not None:
            return retry_after
        return backoff_delay(retry, self._jitter())
