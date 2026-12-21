"""Violates zoneinfo-outside-foz-common: only foz_common builds a ZoneInfo."""

from datetime import datetime
from zoneinfo import ZoneInfo


def today_in(name: str) -> object:
    return datetime.now(ZoneInfo(name)).date()  # expect


def cached(name: str) -> ZoneInfo:
    return ZoneInfo.no_cache(name)  # expect
