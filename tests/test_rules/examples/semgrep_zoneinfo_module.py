"""Violates zoneinfo-outside-foz-common: the module spelling is flagged too."""

import zoneinfo


def zone(name: str) -> object:
    return zoneinfo.ZoneInfo(name)  # expect
