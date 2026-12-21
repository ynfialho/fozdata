"""Errors raised by foz_http. URLs in messages never carry the query string."""

from foz_common.errors import FozError


class HttpError(FozError):
    """Base class for every foz_http failure."""

    def __init__(self, message: str, *, url: str) -> None:
        super().__init__(message)
        self.url = url


class HttpStatusError(HttpError):
    """The server answered with a non-2xx status that is not retried."""

    def __init__(self, *, url: str, status: int) -> None:
        super().__init__(f"GET {url} returned HTTP {status}", url=url)
        self.status = status


class HttpDecodeError(HttpError):
    """The response body was not valid JSON."""

    def __init__(self, *, url: str) -> None:
        super().__init__(f"GET {url} returned a body that is not valid JSON", url=url)


class HttpRequestError(HttpError):
    """The request failed in a way that retrying cannot fix."""

    def __init__(self, *, url: str, reason: str) -> None:
        super().__init__(f"GET {url} failed: {reason}", url=url)
        self.reason = reason


class HttpRedirectError(HttpError):
    """The server redirected more times than allowed."""

    def __init__(self, *, url: str, limit: int) -> None:
        super().__init__(f"GET {url} exceeded {limit} redirects", url=url)
        self.limit = limit


class HttpGiveUpError(HttpError):
    """Every attempt failed with a retryable error."""

    def __init__(self, *, url: str, attempts: int, last_status: int | None) -> None:
        reason = "no response" if last_status is None else f"HTTP {last_status}"
        super().__init__(
            f"GET {url} failed after {attempts} attempts, last result: {reason}",
            url=url,
        )
        self.attempts = attempts
        self.last_status = last_status


class InvalidConfigError(ValueError):
    """An HttpConfig field holds a value that cannot work."""

    def __init__(self, field_name: str, requirement: str) -> None:
        super().__init__(f"{field_name} {requirement}")
        self.field_name = field_name
