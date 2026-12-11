"""PNCP HTTP settings and the paginated listing walk its datasets share.

The consulta API answers an empty listing with HTTP 204 and no body, so pages
are read as raw bytes and an empty body means no records. Its rate limit
answers 429 without Retry-After after a few requests above about one per
second, hence the low rate and the extra retries.

Pages are offsets into a filtered list, so a record leaving or entering the
filter during a walk shifts the next pages: one record is skipped or read
twice. A walk is restarted when ``totalRegistros`` changes, a later page is
empty or short, a key repeats, or the records read differ from the total;
callers drop the repeats. A leave and an enter that cancel out between two
pages stay undetectable, which is why datasets only walk closed past days,
where records can leave the filter but never enter it.
"""

import json
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any, cast

from lume_ingest.contract import HttpClient, HttpConfig, Partition

BASE_URL = "https://pncp.gov.br/api"
REQUESTS_PER_SECOND = 0.5
TIMEOUT_S = 60.0
MAX_RETRIES = 8
HTTP = HttpConfig(
    base_url=BASE_URL,
    requests_per_second=REQUESTS_PER_SECOND,
    timeout_s=TIMEOUT_S,
    max_retries=MAX_RETRIES,
)
MODALITIES_PATH = "pncp/v1/modalidades"
PAGE_SIZE = 50
FIRST_PAGE = 1
DAY_FORMAT = "%Y%m%d"
DATA_KEY = "data"
REMAINING_KEY = "paginasRestantes"
TOTAL_KEY = "totalRegistros"
MAX_WALKS = 3
MODALITY_ID_KEY = "id"


class UnexpectedPayloadError(ValueError):
    """Raised when a PNCP response does not have the documented shape."""


def api_day(partition: Partition) -> str:
    """Return the ``yyyyMMdd`` date PNCP expects for a daily partition."""
    return date.fromisoformat(partition.key).strftime(DAY_FORMAT)


def read_json(
    http: HttpClient, path: str, params: Mapping[str, str] | None = None
) -> Any:
    """GET ``path`` and return its decoded JSON, or None for an empty body."""
    body = b"".join(http.get_stream(path, params))
    if not body.strip():
        return None
    return json.loads(body)


def modality_ids(http: HttpClient) -> list[int]:
    """Return the id of every procurement modality, active or not, ascending."""
    payload = read_json(http, MODALITIES_PATH)
    if not isinstance(payload, list):
        msg = f"{MODALITIES_PATH} did not return a list"
        raise UnexpectedPayloadError(msg)
    ids: list[int] = []
    for item in cast("list[object]", payload):
        value = (
            cast("dict[str, object]", item).get(MODALITY_ID_KEY)
            if isinstance(item, dict)
            else None
        )
        if not isinstance(value, int) or isinstance(value, bool):
            msg = f"{MODALITIES_PATH} has an item without an integer id: {item!r}"
            raise UnexpectedPayloadError(msg)
        ids.append(value)
    return sorted(ids)


class ListingChangedError(UnexpectedPayloadError):
    """Raised when a listing keeps changing size while it is walked."""


@dataclass(frozen=True)
class Page:
    """One page of a PNCP listing."""

    records: list[dict[str, Any]]
    total: int
    remaining: int


def read_page(
    http: HttpClient, path: str, params: Mapping[str, str], number: int
) -> Page | None:
    """Return page ``number`` of a listing, or None when the listing is empty."""
    query = {**params, "pagina": str(number), "tamanhoPagina": str(PAGE_SIZE)}
    payload = read_json(http, path, query)
    if payload is None:
        return None
    if not isinstance(payload, dict):
        msg = f"{path} page {number} is not a JSON object"
        raise UnexpectedPayloadError(msg)
    body = cast("dict[str, Any]", payload)
    records = body.get(DATA_KEY)
    total = body.get(TOTAL_KEY)
    remaining = body.get(REMAINING_KEY)
    if (
        not isinstance(records, list)
        or not isinstance(total, int)
        or not isinstance(remaining, int)
    ):
        msg = f"{path} page {number} lacks {DATA_KEY}, {TOTAL_KEY} or {REMAINING_KEY}"
        raise UnexpectedPayloadError(msg)
    return Page(cast("list[dict[str, Any]]", records), total, remaining)


class _SizeChangedError(Exception):
    pass


def _walk_once(
    http: HttpClient, path: str, params: Mapping[str, str], key_field: str
) -> Iterator[dict[str, Any]]:
    number = FIRST_PAGE
    first_total: int | None = None
    keys: set[object] = set()
    read = 0
    while True:
        page = read_page(http, path, params, number)
        if page is None:
            if first_total is not None:
                raise _SizeChangedError
            return
        if first_total is None:
            first_total = page.total
        last = page.remaining <= 0
        short = not last and len(page.records) != PAGE_SIZE
        if page.total != first_total or short:
            raise _SizeChangedError
        for record in page.records:
            key = record.get(key_field)
            if key is not None and key in keys:
                raise _SizeChangedError
            keys.add(key)
            read += 1
            yield record
        if last:
            if read != first_total:
                raise _SizeChangedError
            return
        number += 1


def walk_pages(
    http: HttpClient, path: str, params: Mapping[str, str], key_field: str
) -> Iterator[dict[str, Any]]:
    """Yield the records of every page of a PNCP listing, from page 1 on.

    ``key_field`` names each record's natural key. When the listing changes
    mid-walk the walk starts over, at most MAX_WALKS times, so records may
    repeat but none is skipped.
    """
    for _ in range(MAX_WALKS):
        try:
            yield from _walk_once(http, path, params, key_field)
        except _SizeChangedError:
            continue
        return
    msg = f"{path} {dict(params)} changed size in {MAX_WALKS} walks"
    raise ListingChangedError(msg)
