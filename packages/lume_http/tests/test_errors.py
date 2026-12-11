import pytest
from lume_http import (
    HttpDecodeError,
    HttpError,
    HttpGiveUpError,
    HttpRedirectError,
    HttpRequestError,
    HttpStatusError,
)

URL = "https://api.example.test/v1/items"


def test_status_error_carries_url_and_status() -> None:
    error = HttpStatusError(url=URL, status=404)
    assert isinstance(error, HttpError)
    assert error.url == URL
    assert error.status == pytest.approx(404)
    assert str(error) == f"GET {URL} returned HTTP 404"


def test_give_up_error_reports_last_status() -> None:
    error = HttpGiveUpError(url=URL, attempts=6, last_status=503)
    assert isinstance(error, HttpError)
    assert error.url == URL
    assert error.attempts == pytest.approx(6)
    assert error.last_status == pytest.approx(503)
    assert str(error) == f"GET {URL} failed after 6 attempts, last result: HTTP 503"


def test_give_up_error_without_response() -> None:
    error = HttpGiveUpError(url=URL, attempts=2, last_status=None)
    assert error.last_status is None
    assert str(error) == f"GET {URL} failed after 2 attempts, last result: no response"


def test_decode_error_carries_url() -> None:
    error = HttpDecodeError(url=URL)
    assert isinstance(error, HttpError)
    assert error.url == URL
    assert str(error) == f"GET {URL} returned a body that is not valid JSON"


def test_request_error_carries_reason() -> None:
    error = HttpRequestError(url=URL, reason="ProxyError")
    assert isinstance(error, HttpError)
    assert error.url == URL
    assert error.reason == "ProxyError"
    assert str(error) == f"GET {URL} failed: ProxyError"


def test_redirect_error_carries_limit() -> None:
    error = HttpRedirectError(url=URL, limit=5)
    assert isinstance(error, HttpError)
    assert error.url == URL
    assert error.limit == pytest.approx(5)
    assert str(error) == f"GET {URL} exceeded 5 redirects"
