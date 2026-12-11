"""API errors as RFC 9457 problem details (``application/problem+json``).

Every error the API returns is a :class:`Problem`. ``type`` is a URI
reference under a configurable base, so clients can tell errors apart without
parsing ``detail``.
"""

import json
from dataclasses import dataclass, field
from http import HTTPStatus
from typing import Any

PROBLEM_CONTENT_TYPE = "application/problem+json"
DEFAULT_PROBLEM_BASE = "/problems/"


GENERIC_TITLE = "Error"


def status_phrase(status: int) -> str:
    """Return the reason phrase of a status, or a generic one if non-standard."""
    try:
        return HTTPStatus(status).phrase
    except ValueError:
        return GENERIC_TITLE


@dataclass(frozen=True)
class Problem:
    """An RFC 9457 problem details object, plus the headers to send with it."""

    status: int
    slug: str
    detail: str
    title: str = ""
    extensions: dict[str, Any] = field(default_factory=dict[str, Any])
    headers: tuple[tuple[str, str], ...] = ()

    def body(self, base: str = DEFAULT_PROBLEM_BASE, instance: str = "") -> bytes:
        """Return the JSON body, with ``type`` resolved against ``base``."""
        document: dict[str, Any] = {
            "type": f"{base}{self.slug}",
            "title": self.title or status_phrase(self.status),
            "status": self.status,
            "detail": self.detail,
        }
        if instance:
            document["instance"] = instance
        document.update(self.extensions)
        return json.dumps(document, separators=(",", ":")).encode()


class ApiError(Exception):
    """An error that ends a request with a problem response."""

    def __init__(self, problem: Problem) -> None:
        super().__init__(problem.detail)
        self.problem = problem


MISSING_KEY = "Send your API key as 'Authorization: Bearer <key>'."
MALFORMED_KEY = "The Authorization header is not a valid bearer API key."
UNKNOWN_KEY = "Unknown API key."
REVOKED_KEY = "This API key was revoked."


def unauthorized(detail: str = MISSING_KEY) -> ApiError:
    """Return a 401 error asking for a bearer API key."""
    return ApiError(
        Problem(
            HTTPStatus.UNAUTHORIZED,
            "unauthorized",
            detail,
            headers=(("WWW-Authenticate", 'Bearer realm="lumescope"'),),
        )
    )


def rate_limited(retry_after: int, headers: tuple[tuple[str, str], ...]) -> ApiError:
    """Return a 429 error telling the client when to retry."""
    return ApiError(
        Problem(
            HTTPStatus.TOO_MANY_REQUESTS,
            "rate-limited",
            f"Rate limit exceeded; retry in {retry_after} s.",
            extensions={"retry_after": retry_after},
            headers=(("Retry-After", str(retry_after)), *headers),
        )
    )


def quota_exceeded(
    used: int, quota: int, upgrade_url: str, headers: tuple[tuple[str, str], ...]
) -> ApiError:
    """Return a 402 error for a spent monthly records quota, with an upgrade link."""
    return ApiError(
        Problem(
            HTTPStatus.PAYMENT_REQUIRED,
            "quota-exceeded",
            f"Monthly records quota of {quota} used ({used}); upgrade to continue.",
            extensions={
                "records_used": used,
                "records_quota": quota,
                "upgrade_url": upgrade_url,
            },
            headers=(("Link", f'<{upgrade_url}>; rel="payment"'), *headers),
        )
    )


def from_status(status: int, detail: str) -> Problem:
    """Return a generic problem for a status raised by the framework."""
    phrase = status_phrase(status)
    slug = f"http-{status}" if phrase == GENERIC_TITLE else phrase.lower()
    return Problem(status, slug.replace(" ", "-"), detail)
