import json
import logging
import re
from collections.abc import Iterator
from datetime import date, timedelta
from typing import Any, cast

from foz_common.errors import FozError
from foz_http import HttpStatusError
from foz_ingest.contract import HttpClient, HttpConfig, Partition

from foz_source_cgu_sanctions.settings import CguSettings

KEY_HEADER = "chave-api-dados"
PAGE_PARAM = "pagina"
FIRST_PAGE = 1
MAX_PAGES = 20_000
LEGAL_ENTITY_CODE = re.compile(
    r"[0-9A-Z]{2}\.[0-9A-Z]{3}\.[0-9A-Z]{3}/[0-9A-Z]{4}-[0-9]{2}|[0-9A-Z]{12}[0-9]{2}"
)
NATURAL_PERSON_CODE = re.compile(r"[0-9*]{3}\.[0-9*]{3}\.[0-9*]{3}-[0-9*]{2}|[0-9]{11}")
logger = logging.getLogger(__name__)
CHECK_WEIGHTS = [6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2]
UNRECOGNISED_LIMIT = 0.01
MODULUS = 11
PADDED_LENGTHS = (12, 13)
UNAUTHORIZED = (401, 403)
PERSON_KEPT_FIELDS = (
    "id",
    "cnpjFormatado",
    "nome",
    "razaoSocialReceita",
    "nomeFantasiaReceita",
    "tipo",
)


class CguConfigError(FozError, RuntimeError):
    """Raised when the API rejects the key, or no key was configured."""


class CguFormatError(FozError, ValueError):
    """Raised when a response lacks a field of the documented shape."""


def snapshot_partitions(
    source: str, dataset: str, since: date, until: date, today: date | None
) -> list[Partition]:
    """Return the snapshot partitions of since..until.

    The API serves only the current listing, so on ``today`` the only
    partition that can be fetched is today's, and only when the range holds
    it: a past range writes nothing. Without ``today``, every day of the
    range, so readers find the snapshots taken on any of them.
    """
    if today is not None:
        days = [today] if since <= today <= until else []
    else:
        days = [since + timedelta(days=n) for n in range((until - since).days + 1)]
    return [Partition(source, dataset, day.isoformat()) for day in days]


def build_http_config(settings: CguSettings | None = None) -> HttpConfig:
    """Return the HTTP settings, sending the API key in its header."""
    key = (settings or CguSettings()).api_key
    return HttpConfig(
        base_url="https://api.portaldatransparencia.gov.br",
        requests_per_second=2.5,
        max_retries=8,
        headers={KEY_HEADER: key},
    )


def read_page(http: HttpClient, path: str, page: int) -> list[dict[str, Any]]:
    """Return the records of one page; an empty body or array is no records."""
    try:
        body = b"".join(http.get_stream(path, {PAGE_PARAM: str(page)}))
    except HttpStatusError as error:
        if error.status in UNAUTHORIZED:
            msg = "FOZ_CGU_API_KEY is missing, empty or rejected by the API"
            raise CguConfigError(msg) from error
        raise
    if not body.strip():
        return []
    try:
        data: Any = json.loads(body)
    except ValueError as error:
        msg = f"{path} page {page} is not JSON"
        raise CguFormatError(msg) from error
    if not isinstance(data, list):
        msg = f"{path} page {page} is not a JSON array"
        raise CguFormatError(msg)
    return [_checked(item, path, page) for item in cast("list[Any]", data)]


def _mapping(value: Any) -> dict[str, Any] | None:
    return cast("dict[str, Any]", value) if isinstance(value, dict) else None


def _checked(item: Any, path: str, page: int) -> dict[str, Any]:
    record = _mapping(item)
    if record is None:
        msg = f"{path} page {page} holds a non-object record"
        raise CguFormatError(msg)
    sanctioned = _mapping(record.get("sancionado"))
    if not isinstance(record.get("id"), int) or sanctioned is None:
        msg = f"{path} page {page} has a record without id or sancionado"
        raise CguFormatError(msg)
    if not isinstance(sanctioned.get("codigoFormatado"), str):
        msg = f"{path} page {page} has a record without sancionado.codigoFormatado"
        raise CguFormatError(msg)
    return record


def _code(record: dict[str, Any]) -> str:
    return record["sancionado"]["codigoFormatado"].strip().upper()


def _check_digit(digits: list[int], weights: list[int]) -> int:
    rest = sum(d * w for d, w in zip(digits, weights, strict=True)) % MODULUS
    return 0 if rest < MODULUS - 9 else MODULUS - rest


def _is_padded_legal_entity(code: str) -> bool:
    if not code.isdigit() or len(code) not in PADDED_LENGTHS:
        return False
    digits = [int(c) for c in code.zfill(14)]
    first = _check_digit(digits[:12], CHECK_WEIGHTS[1:])
    second = _check_digit([*digits[:12], first], CHECK_WEIGHTS)
    return digits[12] == first and digits[13] == second


def is_natural_person(record: dict[str, Any]) -> bool:
    """Return whether the sanctioned party carries a person code."""
    return NATURAL_PERSON_CODE.fullmatch(_code(record)) is not None


def is_legal_entity(record: dict[str, Any]) -> bool:
    """Return whether the sanctioned party is a company; unknown codes are not."""
    code = _code(record)
    return LEGAL_ENTITY_CODE.fullmatch(code) is not None or _is_padded_legal_entity(
        code
    )


def scrub(record: dict[str, Any]) -> dict[str, Any]:
    """Return the record with only the documented company fields of ``pessoa``."""
    person = _mapping(record.get("pessoa"))
    if person is None:
        return record
    kept = {name: person[name] for name in PERSON_KEPT_FIELDS if name in person}
    return {**record, "pessoa": kept}


def walk(http: HttpClient, path: str) -> Iterator[dict[str, Any]]:
    """Yield every company sanction of an endpoint once, page after page.

    Records with a code that is neither company nor person are dropped and
    counted; a completed walk fails when they exceed UNRECOGNISED_LIMIT.
    """
    seen: set[int] = set()
    unrecognised: set[int] = set()
    try:
        for page in range(FIRST_PAGE, MAX_PAGES + 1):
            records = read_page(http, path, page)
            if not records:
                break
            for record in records:
                if record["id"] in seen:
                    continue
                seen.add(record["id"])
                if is_legal_entity(record):
                    yield scrub(record)
                elif not is_natural_person(record):
                    unrecognised.add(record["id"])
        else:
            msg = f"{path} has more than {MAX_PAGES} pages"
            raise CguFormatError(msg)
    finally:
        if unrecognised:
            logger.warning(
                "%s dropped %d records with an unrecognised sancionado code",
                path,
                len(unrecognised),
            )
    if len(unrecognised) > UNRECOGNISED_LIMIT * len(seen):
        msg = (
            f"{path} has {len(unrecognised)} of {len(seen)} records "
            "with unrecognised codes"
        )
        raise CguFormatError(msg)
