"""``GET /v1/catalog``: the structure of every dataset, with no rows.

Any valid key may call it, whatever its plan. It returns no records, so it
meters none. A dataset's routes are the ones this application serves: its
sync, company and snapshot routes, read from the routes the application has
installed. A dataset whose table does not exist yet is marked unavailable and
the reply is not cached.
"""

from collections.abc import Awaitable, Callable
from http import HTTPStatus
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import Response
from fastapi.routing import APIRoute
from lume_datasets.registry import DatasetRegistry, DatasetSpec

from lume_api.core.catalog import Catalog, build_catalog
from lume_api.core.errors import PROBLEM_CONTENT_TYPE
from lume_api.core.query import encode_json
from lume_api.http.app import CATALOG_PATH
from lume_api.http.openapi import PROBLEM, RATE_HEADERS, SCHEMAS
from lume_api.http.routes.companies import HUB
from lume_api.http.routes.datasets import JSON_TYPE, access_of

CACHE_CONTROL = "private, max-age=300"
UNAVAILABLE_CACHE_CONTROL = "no-store"
ROUTE_PREFIXES = ("sync_", "company_", "snapshots_")
Handler = Callable[..., Awaitable[Response]]
ERROR_STATUSES = {
    "401": "Missing, malformed, unknown or revoked API key.",
    "402": "The monthly records quota is spent.",
    "429": "Rate limit exceeded; see Retry-After.",
}


def route_names(spec: DatasetSpec) -> list[str]:
    """Return the names of the routes that serve a dataset, in display order."""
    names = [f"{prefix}{spec.name}" for prefix in ROUTE_PREFIXES]
    if spec.name == HUB:
        names.insert(1, HUB)
    return names


def routes_of(app: FastAPI, spec: DatasetSpec) -> list[str]:
    """Return the paths ``app`` serves for a dataset."""
    by_name = {
        route.name: route.path for route in app.routes if isinstance(route, APIRoute)
    }
    return [by_name[name] for name in route_names(spec) if name in by_name]


def catalog_responses() -> dict[int | str, dict[str, Any]]:
    """Return the ``responses`` of the catalog route."""
    headers = {
        name: {"description": text, "schema": {"type": "integer"}}
        for name, text in RATE_HEADERS.items()
    }
    problem = {PROBLEM_CONTENT_TYPE: {"schema": {"$ref": f"{SCHEMAS}{PROBLEM}"}}}
    responses: dict[int | str, dict[str, Any]] = {
        200: {
            "description": "The structure of every dataset, without rows.",
            "model": Catalog,
            "headers": headers,
        }
    }
    for status, detail in ERROR_STATUSES.items():
        responses[status] = {"description": detail, "content": problem}
    return responses


def catalog_handler(registry: DatasetRegistry) -> Handler:
    """Return the handler of ``/v1/catalog``."""

    async def handler(request: Request) -> Response:
        access = access_of(request)
        types = await access.all_column_types()
        routes = {spec.name: routes_of(request.app, spec) for spec in registry}
        catalog = build_catalog(registry, types, routes)
        complete = all(item.available for item in catalog.data)
        cache = CACHE_CONTROL if complete else UNAVAILABLE_CACHE_CONTROL
        return Response(
            encode_json(catalog.model_dump(mode="json")),
            status_code=HTTPStatus.OK,
            media_type=JSON_TYPE,
            headers={"Cache-Control": cache},
        )

    return handler


def install_catalog_routes(app: FastAPI, registry: DatasetRegistry) -> None:
    """Add ``/v1/catalog``."""
    app.add_api_route(
        CATALOG_PATH,
        catalog_handler(registry),
        methods=["GET"],
        name="catalog",
        operation_id="get_catalog",
        tags=["datasets"],
        summary="Dataset catalog",
        description=(
            "Name, keys, filters, fields with their JSON types, plan, sources, "
            "licence and routes of every dataset. Returns no rows and counts "
            "against no quota."
        ),
        response_model=None,
        responses=catalog_responses(),
    )
