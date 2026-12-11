"""PNCP HTTP settings and the paginated listing walk its datasets share.

The consulta API answers an empty listing with HTTP 204 and no body, so pages
are read as raw bytes and an empty body means no records. Its rate limit
answers 429 without Retry-After after a few requests above about one per
second, hence the low rate and the extra retries.
"""

import json
from collections.abc import Iterator, Mapping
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
    items = cast("list[dict[str, Any]]", payload)
    return sorted(int(item[MODALITY_ID_KEY]) for item in items)


def walk_pages(
    http: HttpClient, path: str, params: Mapping[str, str]
) -> Iterator[dict[str, Any]]:
    """Yield the records of every page of a PNCP listing, from page 1 on."""
    page = FIRST_PAGE
    while True:
        query = {**params, "pagina": str(page), "tamanhoPagina": str(PAGE_SIZE)}
        payload = read_json(http, path, query)
        if payload is None:
            return
        if not isinstance(payload, dict):
            msg = f"{path} page {page} is not a JSON object"
            raise UnexpectedPayloadError(msg)
        body = cast("dict[str, Any]", payload)
        records = body.get(DATA_KEY)
        remaining = body.get(REMAINING_KEY)
        if not isinstance(records, list) or not isinstance(remaining, int):
            msg = f"{path} page {page} lacks {DATA_KEY} or {REMAINING_KEY}"
            raise UnexpectedPayloadError(msg)
        yield from cast("list[dict[str, Any]]", records)
        if remaining <= 0:
            return
        page += 1
