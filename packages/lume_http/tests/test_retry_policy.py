from datetime import UTC, datetime
from typing import Any

import pytest
from lume_http.client import (
    RateLimiter,
    backoff_delay,
    is_retryable_status,
    parse_retry_after,
)

NOW = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.mark.parametrize(
    ("retry", "expected"),
    [
        (0, 1.0),
        (1, 2.0),
        (2, 4.0),
        (3, 8.0),
        (4, 16.0),
        (5, 32.0),
        (6, 60.0),
        (30, 60.0),
    ],
)
def test_backoff_is_exponential_and_capped(retry: int, expected: float) -> None:
    assert backoff_delay(retry, 0.0) == expected


def test_backoff_adds_jitter() -> None:
    assert backoff_delay(1, 0.25) == pytest.approx(2.25)
    assert backoff_delay(10, 0.5) == pytest.approx(60.5)


@pytest.mark.parametrize("status", [429, 500, 502, 503, 504, 599])
def test_retryable_statuses(status: int) -> None:
    assert is_retryable_status(status)


@pytest.mark.parametrize("status", [200, 301, 400, 401, 403, 404, 408, 410, 428, 499])
def test_non_retryable_statuses(status: int) -> None:
    assert not is_retryable_status(status)


def test_retry_after_seconds() -> None:
    assert parse_retry_after("7", NOW) == pytest.approx(7.0)
    assert parse_retry_after(" 120 ", NOW) == pytest.approx(120.0)
    assert parse_retry_after("0", NOW) == 0.0


def test_retry_after_missing_or_garbage() -> None:
    assert parse_retry_after(None, NOW) is None
    assert parse_retry_after("soon", NOW) is None
    assert parse_retry_after("", NOW) is None
    assert parse_retry_after("-5", NOW) is None
    assert parse_retry_after("٣", NOW) is None


def test_retry_after_http_date() -> None:
    assert parse_retry_after("Thu, 01 Jan 2026 00:00:30 GMT", NOW) == pytest.approx(
        30.0
    )


def test_retry_after_http_date_in_the_past_is_zero() -> None:
    assert parse_retry_after("Wed, 31 Dec 2025 23:00:00 GMT", NOW) == 0.0


def test_retry_after_naive_date_is_read_as_utc() -> None:
    assert parse_retry_after("Thu, 01 Jan 2026 00:01:00 -0000", NOW) == pytest.approx(
        60.0
    )


def test_retry_after_uses_given_clock() -> None:
    later = datetime(2026, 1, 1, 0, 0, 10, tzinfo=UTC)
    assert parse_retry_after("Thu, 01 Jan 2026 00:00:30 GMT", later) == pytest.approx(
        20.0
    )


def limiter(fake_time: Any, rps: float) -> RateLimiter:
    return RateLimiter(rps, clock=fake_time.clock, sleep=fake_time.sleep)


def test_first_request_does_not_wait(fake_time: Any) -> None:
    limiter(fake_time, 2).wait()
    assert fake_time.sleeps == []


def test_requests_are_spaced_by_the_interval(fake_time: Any) -> None:
    gate = limiter(fake_time, 4)
    for _ in range(3):
        gate.wait()
    assert fake_time.sleeps == [0.25, 0.25]


def test_elapsed_time_counts_toward_the_interval(fake_time: Any) -> None:
    gate = limiter(fake_time, 1)
    gate.wait()
    fake_time.now += 0.4
    gate.wait()
    assert fake_time.sleeps == [pytest.approx(0.6)]


def test_no_wait_once_the_interval_has_passed(fake_time: Any) -> None:
    gate = limiter(fake_time, 1)
    gate.wait()
    fake_time.now += 5
    gate.wait()
    assert fake_time.sleeps == []


def test_no_sleep_exactly_at_the_interval(fake_time: Any) -> None:
    gate = limiter(fake_time, 1)
    gate.wait()
    fake_time.now += 1.0
    gate.wait()
    assert fake_time.sleeps == []


def test_interval_restarts_after_a_long_pause(fake_time: Any) -> None:
    gate = limiter(fake_time, 1)
    gate.wait()
    fake_time.now += 10
    gate.wait()
    gate.wait()
    assert fake_time.sleeps == [1.0]


def test_backoff_exponent_is_capped_for_huge_retry_counts() -> None:
    assert backoff_delay(100_000, 0.5) == pytest.approx(60.5)
