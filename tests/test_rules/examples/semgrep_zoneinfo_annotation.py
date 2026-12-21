"""Allowed by zoneinfo-outside-foz-common: annotating is not building."""

from datetime import tzinfo
from zoneinfo import ZoneInfo

from foz_common.clock import local_date, zone_of


def local(at: object, zone: ZoneInfo | tzinfo) -> object:
    return local_date(at, zone)


def default() -> ZoneInfo:
    return zone_of("America/Sao_Paulo")
