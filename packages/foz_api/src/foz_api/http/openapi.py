"""The OpenAPI document: one record and one page schema per dataset.

FastAPI describes the routes; this module adds what the registry knows and
the code cannot show: each dataset's fields and filters, its licence and
attribution, the problem document of every error, the bearer scheme, the
``RateLimit-*`` headers and the NDJSON form of a sync page. The document is
exported to ``api/openapi.json`` and a test fails when the file is stale.
"""

from typing import Any, Literal

from fastapi import FastAPI
from fastapi.openapi.utils import get_openapi
from foz_datasets.registry import DatasetRegistry, DatasetSpec

from foz_api.core.errors import PROBLEM_CONTENT_TYPE
from foz_api.core.query import (
    MAX_JSON_LIMIT,
    MAX_NDJSON_LIMIT,
    NDJSON_TYPE,
    RANGE_OPERATORS,
)
from foz_api.core.routing import HELD_IDLE_SECONDS, MAX_FULL_LIMIT, is_pruned

PageKind = Literal["sync", "lookup", "hub"]
SUFFIX = {"sync": "Page", "lookup": "Lookup", "hub": "Row"}
SCHEMAS = "#/components/schemas/"
PROBLEM = "Problem"
COVERAGE = "Coverage"
BEARER = "bearerAuth"
RATE_HEADERS = {
    "RateLimit-Limit": "Requests allowed in the current window.",
    "RateLimit-Remaining": "Requests left in the current window.",
    "RateLimit-Reset": "Seconds until the window resets.",
}
ERRORS = {
    "400": "The cursor is not valid.",
    "401": "Missing, malformed, unknown or revoked API key.",
    "402": "The monthly records quota is spent.",
    "403": "The dataset needs a higher plan.",
    "404": "Nothing found.",
    "422": "A parameter is not valid.",
    "429": "Rate limit exceeded; see Retry-After.",
}
SYNC_ERRORS = {
    "403": "The dataset needs a higher plan, or the request reaches history and "
    "the plan does not (history-required).",
    "503": "The server is busy, or the history is not available; see Retry-After.",
    "504": "The history query took too long.",
}
SYNC_PROPERTIES: dict[str, Any] = {
    "updated_at": {"type": "string", "format": "date-time"},
    "row_id": {"type": "integer"},
    "deleted_at": {"type": ["string", "null"], "format": "date-time"},
}


def schema_name(spec: DatasetSpec, suffix: str) -> str:
    """Return the component name of a dataset's schema, e.g. ``AwardsRecord``."""
    return "".join(part.title() for part in spec.name.split("_")) + suffix


def coverage_note(spec: DatasetSpec) -> str:
    """Return what a dataset's sync description says about recent and full reads."""
    if not is_pruned(spec):
        return ""
    window = spec.hot_window
    asks = "history=true"
    if window is not None and window.column in spec.filters:
        asks += (
            f", or a filter on {window.column} that starts before the recent window,"
        )
    return (
        "Returns the recent rows unless the request asks for the history: "
        f"{asks} reads the full dataset on a plan with history, and gets a 403 "
        "(history-required) on any other. The coverage object says which one was "
        "read and whether older rows may be missing (partial). A cursor belongs to "
        "the read that issued it. When the recent window moves past the filter of a "
        "recent cursor, a plan with history keeps syncing; on any other plan, move "
        "the filter to the new window start and keep the cursor. In the "
        "history, __gte and __lte on text can order spaces, punctuation and accents "
        "differently than in the recent rows. "
    )


def _problem_ref() -> dict[str, Any]:
    return {PROBLEM_CONTENT_TYPE: {"schema": {"$ref": f"{SCHEMAS}{PROBLEM}"}}}


def route_responses(spec: DatasetSpec, page: PageKind) -> dict[int | str, Any]:
    """Return the ``responses`` of a dataset route, errors included."""
    headers = {
        name: {"description": text, "schema": {"type": "integer"}}
        for name, text in RATE_HEADERS.items()
    }
    content: dict[str, Any] = {
        "application/json": {
            "schema": {"$ref": f"{SCHEMAS}{schema_name(spec, SUFFIX[page])}"}
        }
    }
    description = f"A {spec.name} row." if page == "hub" else f"A page of {spec.name}."
    if page == "sync":
        content[NDJSON_TYPE] = {
            "schema": {"$ref": f"{SCHEMAS}{schema_name(spec, 'Record')}"}
        }
        description += (
            f" JSON pages hold up to {MAX_JSON_LIMIT} rows. With Accept: "
            f"{NDJSON_TYPE} a page holds up to {MAX_NDJSON_LIMIT} rows, one "
            'per line, followed by a last line {"_meta": {"next_cursor", '
            '"has_more", "records", "coverage"}}. A response is cut when the '
            f"client reads nothing for {HELD_IDLE_SECONDS:g} seconds: one without "
            "the _meta line is incomplete, and the rows already sent still count. "
            "Repeat the request; if it is cut again, ask for a smaller limit, or "
            "read the whole page before processing it."
        )
        if is_pruned(spec):
            description += f" A page of the full dataset holds up to {MAX_FULL_LIMIT}."
    responses: dict[int | str, Any] = {
        200: {"description": description, "content": content, "headers": headers}
    }
    errors = {**ERRORS, **SYNC_ERRORS} if page == "sync" else ERRORS
    for status, detail in errors.items():
        if page != "hub" and status == "404":
            continue
        responses[status] = {"description": detail, "content": _problem_ref()}
    return responses


def filter_parameters(spec: DatasetSpec) -> list[dict[str, Any]]:
    """Return the query parameters of a dataset's filters."""
    parameters: list[dict[str, Any]] = []
    window = spec.hot_window
    for column in spec.filters:
        description = f"Filter on {column}."
        if window is not None and window.null_is_hot and column == window.column:
            description += (
                f" Rows with no {column} (open-ended) count as recent but never "
                "match this parameter: leave the filter out to get them too."
            )
        parameters.extend(
            {
                "name": f"{column}{suffix}",
                "in": "query",
                "required": False,
                "schema": {"type": "string"},
                "description": description,
            }
            for suffix in ("", *RANGE_OPERATORS)
        )
    return parameters


def dataset_schemas(spec: DatasetSpec) -> dict[str, Any]:
    """Return the record and page schemas of a dataset."""
    fields: dict[str, dict[str, Any]] = {name: {} for name in spec.fields}
    record = f"{SCHEMAS}{schema_name(spec, 'Record')}"
    row = f"{SCHEMAS}{schema_name(spec, 'Row')}"
    return {
        schema_name(spec, "Row"): {
            "type": "object",
            "description": f"A live row of {spec.name}. {spec.attribution}",
            "properties": fields,
            "required": list(spec.fields),
            "x-license": spec.license,
            "x-attribution": spec.attribution,
        },
        schema_name(spec, "Lookup"): {
            "type": "object",
            "properties": {
                "data": {"type": "array", "items": {"$ref": row}},
                "has_more": {"type": "boolean"},
            },
            "required": ["data", "has_more"],
        },
        schema_name(spec, "Record"): {
            "type": "object",
            "description": f"A row of {spec.name}. {spec.attribution}",
            "properties": {**fields, **SYNC_PROPERTIES},
            "required": [*spec.fields, *SYNC_PROPERTIES],
            "x-license": spec.license,
            "x-attribution": spec.attribution,
        },
        schema_name(spec, "Page"): {
            "type": "object",
            "properties": {
                "data": {"type": "array", "items": {"$ref": record}},
                "next_cursor": {"type": ["string", "null"]},
                "has_more": {"type": "boolean"},
                "coverage": {"$ref": f"{SCHEMAS}{COVERAGE}"},
            },
            "required": ["data", "has_more", "coverage"],
        },
    }


def coverage_schema() -> dict[str, Any]:
    """Return the schema of the ``coverage`` object of a sync page."""
    return {
        "type": "object",
        "description": "Which part of the dataset a sync page was read from.",
        "properties": {
            "scope": {
                "type": "string",
                "enum": ["recent", "full"],
                "description": "recent: the recent window; full: every row.",
            },
            "partial": {
                "type": "boolean",
                "description": "Whether older rows that match may be missing. "
                "history=true reads them, on a plan with history.",
            },
            "window": {
                "type": ["object", "null"],
                "description": "The column and first day of the recent window; "
                "null for a dataset without one of its own.",
                "properties": {
                    "column": {"type": "string"},
                    "start": {"type": "string", "format": "date"},
                },
                "required": ["column", "start"],
            },
            "through": {
                "type": ["string", "null"],
                "format": "date-time",
                "description": "The last updated_at the history holds complete; "
                "rows are as they were at that moment, and later changes arrive "
                "after the next daily update. Null when the page was not read "
                "from the history.",
            },
        },
        "required": ["scope", "partial", "window", "through"],
    }


def problem_schema() -> dict[str, Any]:
    """Return the schema of an RFC 9457 problem document."""
    return {
        "type": "object",
        "properties": {
            "type": {"type": "string"},
            "title": {"type": "string"},
            "status": {"type": "integer"},
            "detail": {"type": "string"},
            "instance": {"type": "string"},
        },
        "required": ["type", "title", "status", "detail"],
        "additionalProperties": True,
    }


def build_openapi(app: FastAPI, registry: DatasetRegistry) -> dict[str, Any]:
    """Return the OpenAPI document of ``app`` with the registry's schemas."""
    document = get_openapi(
        title=app.title, version=app.version, routes=app.routes, tags=None
    )
    components = document.setdefault("components", {})
    schemas = components.setdefault("schemas", {})
    schemas[PROBLEM] = problem_schema()
    schemas[COVERAGE] = coverage_schema()
    for spec in registry:
        schemas.update(dataset_schemas(spec))
    components["securitySchemes"] = {BEARER: {"type": "http", "scheme": "bearer"}}
    document["security"] = [{BEARER: []}]
    document["info"]["description"] = " ".join(
        f"{spec.name}: {spec.attribution}" for spec in registry
    )
    return document


def install_openapi(app: FastAPI, registry: DatasetRegistry) -> None:
    """Make ``app.openapi()`` return the document built from ``registry``."""

    def openapi() -> dict[str, Any]:
        if app.openapi_schema is None:
            app.openapi_schema = build_openapi(app, registry)
        return app.openapi_schema

    app.openapi = openapi
