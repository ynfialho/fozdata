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
import logging
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date
from typing import Any, cast

from foz_common.errors import FozError
from foz_http import HttpStatusError
from foz_ingest.contract import HttpClient, HttpConfig, Partition

logger = logging.getLogger(__name__)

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
MAX_PAGE_SIZE = 500
FIRST_PAGE = 1
DAY_FORMAT = "%Y%m%d"
DATA_KEY = "data"
REMAINING_KEY = "paginasRestantes"
TOTAL_KEY = "totalRegistros"
MAX_WALKS = 3
MODALITY_ID_KEY = "id"


class UnexpectedPayloadError(FozError, ValueError):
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


def read_array(
    http: HttpClient, path: str, params: Mapping[str, str] | None = None
) -> list[dict[str, Any]]:
    """GET ``path`` and return its JSON array, empty for an empty body."""
    payload = read_json(http, path, params)
    if payload is None:
        return []
    if not isinstance(payload, list):
        msg = f"{path} did not return a list"
        raise UnexpectedPayloadError(msg)
    items = cast("list[object]", payload)
    if not all(isinstance(item, dict) for item in items):
        msg = f"{path} returned an item that is not a JSON object"
        raise UnexpectedPayloadError(msg)
    return cast("list[dict[str, Any]]", items)


def read_array_if_present(
    http: HttpClient, path: str, params: Mapping[str, str] | None = None
) -> list[dict[str, Any]]:
    """Like ``read_array``, but a 404 or 410 answer is an empty list, logged."""
    try:
        return read_array(http, path, params)
    except HttpStatusError as error:
        if error.status not in GONE_STATUSES:
            raise
        logger.warning("%s is gone (HTTP %d), skipped", path, error.status)
        return []


def is_item_number(value: object) -> bool:
    """Return whether ``value`` is an integer item number, not a bool."""
    return isinstance(value, int) and not isinstance(value, bool)


CONTROL_NUMBER = re.compile(r"^(?P<cnpj>\d{14})-\d+-(?P<sequence>\d+)/(?P<year>\d{4})$")
NATURAL_PERSON_KINDS = frozenset({"PF", "PE"})
GONE_STATUSES = frozenset({404, 410})
PERSON_DIGITS = 11


@dataclass(frozen=True)
class ProcurementRef:
    """The path parts that address one procurement under ``pncp/v1``."""

    control_number: str
    cnpj: str
    year: int
    sequence: int

    @property
    def path(self) -> str:
        """Return the procurement's path under the PNCP API."""
        return f"pncp/v1/orgaos/{self.cnpj}/compras/{self.year}/{self.sequence}"


def parse_control_number(value: object) -> ProcurementRef:
    """Return the procurement a ``numeroControlePNCP`` identifies."""
    match = CONTROL_NUMBER.match(value) if isinstance(value, str) else None
    if match is None:
        msg = f"not a procurement control number: {value!r}"
        raise UnexpectedPayloadError(msg)
    return ProcurementRef(
        str(value), match["cnpj"], int(match["year"]), int(match["sequence"])
    )


def mask_natural_person(
    record: dict[str, Any], kind: str, identifier: str, name: str
) -> dict[str, Any]:
    """Return ``record`` without the identifier and name of a natural person.

    A party whose ``kind`` is PF or PE (foreign natural person), or whose
    identifier has 11 digits once punctuation is removed, is a person, not a
    company: both fields become null so the lake never stores a personal
    document.
    """
    value = record.get(identifier)
    digits = re.sub(r"\D", "", value) if isinstance(value, str) else ""
    person = record.get(kind) in NATURAL_PERSON_KINDS or len(digits) == PERSON_DIGITS
    if not person:
        return record
    return {**record, identifier: None, name: None}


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
    http: HttpClient,
    path: str,
    params: Mapping[str, str],
    number: int,
    page_size: int = PAGE_SIZE,
) -> Page | None:
    """Return page ``number`` of a listing, or None when the listing is empty."""
    query = {**params, "pagina": str(number), "tamanhoPagina": str(page_size)}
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
    http: HttpClient,
    path: str,
    params: Mapping[str, str],
    key_field: str,
    page_size: int,
) -> Iterator[dict[str, Any]]:
    number = FIRST_PAGE
    first_total: int | None = None
    keys: set[object] = set()
    read = 0
    while True:
        page = read_page(http, path, params, number, page_size)
        if page is None:
            if first_total is not None:
                raise _SizeChangedError
            return
        if first_total is None:
            first_total = page.total
        last = page.remaining <= 0
        short = not last and len(page.records) != page_size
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
    http: HttpClient,
    path: str,
    params: Mapping[str, str],
    key_field: str,
    page_size: int = PAGE_SIZE,
) -> Iterator[dict[str, Any]]:
    """Yield the records of every page of a PNCP listing, from page 1 on.

    ``key_field`` names each record's natural key. When the listing changes
    mid-walk the walk starts over, at most MAX_WALKS times, so records may
    repeat but none is skipped.
    """
    for _ in range(MAX_WALKS):
        try:
            yield from _walk_once(http, path, params, key_field, page_size)
        except _SizeChangedError:
            continue
        return
    msg = f"{path} {dict(params)} changed size in {MAX_WALKS} walks"
    raise ListingChangedError(msg)
