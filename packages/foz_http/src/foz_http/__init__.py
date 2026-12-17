"""The only HTTP client Lumescope code may use."""

from foz_http.client import HttpClient
from foz_http.config import HttpConfig
from foz_http.errors import (
    HttpDecodeError,
    HttpError,
    HttpGiveUpError,
    HttpRedirectError,
    HttpRequestError,
    HttpStatusError,
    InvalidConfigError,
)

__all__ = [
    "HttpClient",
    "HttpConfig",
    "HttpDecodeError",
    "HttpError",
    "HttpGiveUpError",
    "HttpRedirectError",
    "HttpRequestError",
    "HttpStatusError",
    "InvalidConfigError",
]
