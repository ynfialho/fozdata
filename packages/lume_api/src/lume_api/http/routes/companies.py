"""Company routes: ``/v1/companies/{cnpj}`` and ``/v1/companies/{cnpj}/{dataset}``.

A dataset is reachable by company when the registry gives it an ``entity_keys``
entry of type ``cnpj``; the rows returned are those where any of those columns
equals the CNPJ (an award is found by its supplier or its buyer). The hub is
the dataset named ``company``. Lookups hide soft-deleted rows and answer with
an ``ETag``; ``If-None-Match`` gets a 304 that meters nothing.
"""

import hashlib
from collections.abc import Awaitable, Callable
from http import HTTPStatus
from typing import Annotated

from fastapi import FastAPI, Query, Request
from fastapi.responses import Response
from lume_common.types import Cnpj
from lume_datasets.registry import DatasetRegistry, DatasetSpec

from lume_api.core.errors import ApiError, Problem
from lume_api.core.query import (
    DEFAULT_LIMIT,
    MAX_JSON_LIMIT,
    DatasetAccess,
    encode_json,
    invalid,
    lookup_query,
    parse_filters,
    record_dict,
    require_plan,
)
from lume_api.http.app import charge, principal_of
from lume_api.http.openapi import filter_parameters, route_responses
from lume_api.http.routes.datasets import JSON_TYPE, access_of, within_quota

HUB = "company"
LOOKUP_RESERVED = frozenset({"limit"})
CACHE_CONTROL = "private, no-cache"
Handler = Callable[..., Awaitable[Response]]


def company_columns(spec: DatasetSpec) -> list[str]:
    """Return the columns of a dataset that hold a CNPJ."""
    return [key.column for key in spec.entity_keys if key.type == "cnpj"]


def parse_cnpj(value: str) -> str:
    """Return the validated CNPJ, raising a 422 if it is not one."""
    try:
        return str(Cnpj.from_masked(value))
    except ValueError as error:
        problem = Problem(
            HTTPStatus.UNPROCESSABLE_ENTITY, "invalid-cnpj", f"Invalid CNPJ: {error}."
        )
        raise ApiError(problem) from error


def conditional(request: Request, body: bytes) -> Response:
    """Return ``body`` with its ETag, or a 304 when the client already has it."""
    etag = '"' + hashlib.sha256(body).hexdigest()[:32] + '"'
    headers = {"ETag": etag, "Cache-Control": CACHE_CONTROL}
    if etag in [t.strip() for t in request.headers.get("if-none-match", "").split(",")]:
        return Response(status_code=HTTPStatus.NOT_MODIFIED, headers=headers)
    return Response(body, media_type=JSON_TYPE, headers=headers)


async def _rows(
    request: Request, spec: DatasetSpec, cnpj: str, limit: int
) -> tuple[list[dict[str, object]], bool]:
    require_plan(spec, principal_of(request).plan.tier)
    access: DatasetAccess = access_of(request)
    limit = await within_quota(request, limit)
    conditions = parse_filters(
        spec,
        request.query_params.multi_items(),
        await access.column_types(spec),
        LOOKUP_RESERVED,
    )
    query = lookup_query(
        spec,
        columns=company_columns(spec),
        value=parse_cnpj(cnpj),
        limit=limit,
        conditions=conditions,
    )
    found = await access.pool.fetch(query.sql, *query.args)
    rows = [record_dict(spec, row, sync=False) for row in found[:limit]]
    return rows, len(found) > limit


def lookup_handler(spec: DatasetSpec) -> Handler:
    """Return the handler of ``/v1/companies/{cnpj}/{dataset}``."""

    async def handler(
        request: Request,
        cnpj: str,
        limit: Annotated[int, Query(ge=1, le=MAX_JSON_LIMIT)] = DEFAULT_LIMIT,
    ) -> Response:
        rows, more = await _rows(request, spec, cnpj, limit)
        response = conditional(request, encode_json({"data": rows, "has_more": more}))
        if response.status_code == HTTPStatus.OK:
            await charge(request, len(rows))
        return response

    return handler


def hub_handler(spec: DatasetSpec) -> Handler:
    """Return the handler of ``/v1/companies/{cnpj}``."""

    async def handler(request: Request, cnpj: str) -> Response:
        if request.query_params:
            msg = "This route takes no query parameters."
            raise invalid(msg)
        rows, _ = await _rows(request, spec, cnpj, 1)
        if not rows:
            raise ApiError(
                Problem(HTTPStatus.NOT_FOUND, "not-found", "No company has that CNPJ.")
            )
        response = conditional(request, encode_json(rows[0]))
        if response.status_code == HTTPStatus.OK:
            await charge(request, 1)
        return response

    return handler


def install_company_routes(app: FastAPI, registry: DatasetRegistry) -> None:
    """Add the company hub and one lookup route per CNPJ-linked dataset."""
    names = registry.names()
    if HUB in names:
        hub = registry.get(HUB)
        app.add_api_route(
            "/v1/companies/{cnpj}",
            hub_handler(hub),
            methods=["GET"],
            name="company",
            operation_id="get_company",
            tags=["companies"],
            summary="Get a company",
            response_model=None,
            responses=route_responses(hub, page="hub"),
        )
    for spec in registry:
        if spec.name == HUB or not company_columns(spec):
            continue
        app.add_api_route(
            f"/v1/companies/{{cnpj}}/{spec.name}",
            lookup_handler(spec),
            methods=["GET"],
            name=f"company_{spec.name}",
            operation_id=f"company_{spec.name}",
            tags=["companies"],
            summary=f"{spec.name} of a company",
            description=f"License: {spec.license} Attribution: {spec.attribution}",
            response_model=None,
            responses=route_responses(spec, page="lookup"),
            openapi_extra={"parameters": filter_parameters(spec)},
        )
