"""``GET /v1/catalog``: the structure of every dataset, with no rows.

Any valid key may call it, whatever its plan. It returns no records, so it
meters none. A dataset's routes are the ones this application serves: its
sync route and, when it has a CNPJ entity key, its company route.
"""

from collections.abc import Awaitable, Callable
from http import HTTPStatus
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import Response
from lume_datasets.registry import DatasetRegistry, DatasetSpec

from lume_api.core.catalog import Catalog, build_catalog
from lume_api.core.errors import PROBLEM_CONTENT_TYPE
from lume_api.core.query import encode_json
from lume_api.http.openapi import PROBLEM, RATE_HEADERS, SCHEMAS
from lume_api.http.routes.companies import HUB, company_columns
from lume_api.http.routes.datasets import JSON_TYPE, access_of

CATALOG_PATH = "/v1/catalog"
CACHE_CONTROL = "private, max-age=300"
HUB_ROUTE = "/v1/companies/{cnpj}"
Handler = Callable[..., Awaitable[Response]]
ERROR_STATUSES = {
    "401": "Missing, malformed, unknown or revoked API key.",
    "402": "The monthly records quota is spent.",
    "429": "Rate limit exceeded; see Retry-After.",
}


def routes_of(spec: DatasetSpec) -> list[str]:
    """Return the paths that serve a dataset."""
    routes = [f"/v1/datasets/{spec.name}"]
    if spec.name == HUB:
        routes.append(HUB_ROUTE)
    elif company_columns(spec):
        routes.append(f"{HUB_ROUTE}/{spec.name}")
    return routes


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
        types = {spec.name: await access.column_types(spec) for spec in registry}
        routes = {spec.name: routes_of(spec) for spec in registry}
        catalog = build_catalog(registry, types, routes)
        return Response(
            encode_json(catalog.model_dump(mode="json")),
            status_code=HTTPStatus.OK,
            media_type=JSON_TYPE,
            headers={"Cache-Control": CACHE_CONTROL},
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
