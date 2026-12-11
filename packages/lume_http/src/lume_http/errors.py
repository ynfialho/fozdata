"""Errors raised by lume_http. URLs in messages never carry the query string."""


class HttpError(Exception):
    """Base class for every lume_http failure."""

    def __init__(self, message: str, *, url: str) -> None:
        super().__init__(message)
        self.url = url


class HttpStatusError(HttpError):
    """The server answered with a status that is not retried (4xx except 429)."""

    def __init__(self, *, url: str, status: int) -> None:
        super().__init__(f"GET {url} returned HTTP {status}", url=url)
        self.status = status


class HttpDecodeError(HttpError):
    """The response body was not valid JSON."""

    def __init__(self, *, url: str) -> None:
        super().__init__(f"GET {url} returned a body that is not valid JSON", url=url)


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
