"""Tests for the clock module, the one place a timestamp becomes a date."""

from datetime import UTC, date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import pytest
from foz_common.clock import local_date, local_month, zone_of

SAO_PAULO = ZoneInfo("America/Sao_Paulo")
NEW_YEAR_UTC = datetime(2026, 1, 1, 1, 30, tzinfo=UTC)


def test_the_local_date_is_the_day_before_when_utc_has_rolled_over() -> None:
    assert NEW_YEAR_UTC.date() == date(2026, 1, 1)
    assert local_date(NEW_YEAR_UTC, SAO_PAULO) == date(2025, 12, 31)


def test_the_local_date_equals_the_utc_date_at_midday() -> None:
    noon = datetime(2026, 1, 1, 15, 0, tzinfo=UTC)
    assert local_date(noon, SAO_PAULO) == date(2026, 1, 1)


def test_the_local_date_is_the_next_day_east_of_utc() -> None:
    late = datetime(2026, 1, 1, 23, 30, tzinfo=UTC)
    assert local_date(late, ZoneInfo("Asia/Tokyo")) == date(2026, 1, 2)


def test_a_fixed_offset_stamp_is_converted_to_the_zone() -> None:
    stamp = datetime(2026, 1, 1, 0, 30, tzinfo=timezone(timedelta(hours=-3)))
    assert local_date(stamp, SAO_PAULO) == date(2026, 1, 1)
    assert local_date(stamp, UTC) == date(2026, 1, 1)
    late = datetime(2025, 12, 31, 22, 0, tzinfo=timezone(timedelta(hours=-3)))
    assert local_date(late, UTC) == date(2026, 1, 1)


def test_a_naive_datetime_is_rejected() -> None:
    with pytest.raises(ValueError, match="naive"):
        local_date(datetime(2026, 1, 1, 1, 30), SAO_PAULO)


def test_the_local_month_follows_the_local_date() -> None:
    assert local_month(NEW_YEAR_UTC, SAO_PAULO) == "2025-12"
    assert local_month(NEW_YEAR_UTC, UTC) == "2026-01"


def test_a_naive_datetime_has_no_month() -> None:
    with pytest.raises(ValueError, match="naive"):
        local_month(datetime(2026, 1, 1), SAO_PAULO)


def test_zone_of_builds_a_known_zone() -> None:
    assert zone_of("America/Sao_Paulo") == SAO_PAULO


def test_zone_of_rejects_an_unknown_zone() -> None:
    with pytest.raises(ZoneInfoNotFoundError):
        zone_of("Mars/Olympus")
