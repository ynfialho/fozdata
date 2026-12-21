"""The one place a timestamp becomes a calendar date or a month.

Foz Data keeps timestamps in UTC and decides what day it is in the configured
timezone. Code that needs a local date calls :func:`local_date` or
:func:`local_month`; a naive datetime is a bug and is rejected.
"""

from datetime import date, datetime, tzinfo
from zoneinfo import ZoneInfo

MONTH_FORMAT = "%Y-%m"


def zone_of(name: str) -> ZoneInfo:
    """Return the IANA timezone called ``name``, ZoneInfoNotFoundError if unknown."""
    return ZoneInfo(name)


def local_date(at: datetime, zone: tzinfo) -> date:
    """Return the calendar date of the instant ``at`` in ``zone``."""
    if at.utcoffset() is None:
        msg = "local_date needs a timezone-aware datetime, got a naive one"
        raise ValueError(msg)
    return at.astimezone(zone).date()


def local_month(at: datetime, zone: tzinfo) -> str:
    """Return the ``YYYY-MM`` month of the instant ``at`` in ``zone``."""
    return local_date(at, zone).strftime(MONTH_FORMAT)
