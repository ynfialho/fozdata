"""Company routes: ``/v1/companies/{cnpj}`` and ``/v1/companies/{cnpj}/{dataset}``.

A dataset is reachable by company when the registry gives it an ``entity_keys``
entry of type ``cnpj``; the rows returned are those where any of those columns
equals the CNPJ (an award is found by its supplier or its buyer). The hub is
the dataset named ``company``. ``/v1/companies/{cnpj}/totals`` reads the
internal ``supplier_totals`` table: the all-time totals of a supplier, kept out
of the OpenAPI document. Lookups hide soft-deleted rows and answer with
an ``ETag``; ``If-None-Match`` gets a 304 that meters nothing.
"""

import hashlib
from collections.abc import Awaitable, Callable
from http import HTTPStatus
from typing import Annotated

from fastapi import FastAPI, Query, Request
from fastapi.responses import Response
from foz_common.types import Cnpj
from foz_datasets.registry import DatasetRegistry, DatasetSpec

from foz_api.core.errors import ApiError, Problem
from foz_api.core.query import (
    DEFAULT_LIMIT,
    MAX_JSON_LIMIT,
    DatasetAccess,
    Match,
    encode_json,
    invalid,
    lookup_query,
    parse_filters,
    record_dict,
    require_plan,
)
from foz_api.core.routing import is_pruned
from foz_api.http.app import charge, principal_of
from foz_api.http.openapi import filter_parameters, route_responses
from foz_api.http.routes.datasets import JSON_TYPE, access_of, within_quota

HUB = "company"
TOTALS = "supplier_totals"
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
    match = Match(company_columns(spec), parse_cnpj(cnpj))
    query = lookup_query(spec, match, limit=limit, conditions=conditions)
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


def totals_handler(spec: DatasetSpec) -> Handler:
    """Return the handler of ``/v1/companies/{cnpj}/totals``."""

    async def handler(request: Request, cnpj: str) -> Response:
        if request.query_params:
            msg = "This route takes no query parameters."
            raise invalid(msg)
        require_plan(spec, principal_of(request).plan.tier)
        match = Match(company_columns(spec), parse_cnpj(cnpj))
        query = lookup_query(spec, match, limit=1)
        found = await access_of(request).pool.fetch(query.sql, *query.args)
        if not found:
            raise ApiError(
                Problem(
                    HTTPStatus.NOT_FOUND,
                    "not-found",
                    "No totals are recorded for that CNPJ.",
                )
            )
        response = conditional(
            request, encode_json(record_dict(spec, found[0], sync=False))
        )
        if response.status_code == HTTPStatus.OK:
            await charge(request, 1)
        return response

    return handler


def lookup_description(spec: DatasetSpec) -> str:
    """Return the OpenAPI description of a dataset's company lookup."""
    terms = f"License: {spec.license} Attribution: {spec.attribution}"
    if not is_pruned(spec):
        return terms
    return (
        "Reads only the recent rows: a filter on older dates can return an empty "
        f"list although older rows exist. /v1/datasets/{spec.name} with "
        f"history=true reads them, on a plan with history. {terms}"
    )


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
    internal = registry.with_internal()
    if TOTALS in internal.names():
        app.add_api_route(
            "/v1/companies/{cnpj}/totals",
            totals_handler(internal.get(TOTALS)),
            methods=["GET"],
            name="company_totals",
            operation_id="company_totals",
            tags=["companies"],
            summary="All-time totals of a supplier",
            response_model=None,
            include_in_schema=False,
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
            description=lookup_description(spec),
            response_model=None,
            responses=route_responses(spec, page="lookup"),
            openapi_extra={"parameters": filter_parameters(spec)},
        )
