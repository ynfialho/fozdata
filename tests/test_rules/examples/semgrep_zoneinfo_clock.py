"""Allowed by zoneinfo-outside-foz-common: foz_common builds the ZoneInfo."""

from zoneinfo import ZoneInfo


def zone_of(name: str) -> ZoneInfo:
    return ZoneInfo(name)
