"""``GET /v1/datasets/{dataset}``: one sync route per dataset in the registry.

The handler is the same for every dataset; only the registry entry differs.
JSON pages hold up to 1,000 rows. With ``Accept: application/x-ndjson`` a page
holds up to 50,000 rows and is streamed from a server-side cursor: one row per
line, then a last line ``{"_meta": {"next_cursor": ..., "has_more": ...,
"records": ...}}``. Records metered are the rows actually sent.
"""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated

import asyncpg
from fastapi import FastAPI, Query, Request
from fastapi.responses import Response, StreamingResponse
from lume_datasets.registry import DatasetRegistry, DatasetSpec

from lume_api.core.query import (
    NDJSON_TYPE,
    Cursor,
    DatasetAccess,
    RowStream,
    SyncWindow,
    decode_cursor,
    encode_cursor,
    encode_json,
    page_limit,
    parse_filters,
    position_of,
    record_dict,
    require_plan,
    sync_query,
    wants_ndjson,
)
from lume_api.http.app import charge, principal_of
from lume_api.http.openapi import filter_parameters, route_responses

SYNC_RESERVED = frozenset({"updated_since", "cursor", "limit"})
JSON_TYPE = "application/json"
Handler = Callable[..., Awaitable[Response]]


def access_of(request: Request) -> DatasetAccess:
    """Return the dataset access of the application serving the request."""
    access: DatasetAccess = request.app.state.datasets
    return access


@dataclass(frozen=True)
class Page:
    """A sync page being streamed: what it is, and where it started."""

    spec: DatasetSpec
    size: int
    start: Cursor | None


async def _ndjson_lines(
    request: Request, page: Page, stream: RowStream, first: list[asyncpg.Record]
) -> AsyncIterator[bytes]:
    spec = page.spec
    sent = 0
    last = page.start
    try:
        batch = first
        while batch:
            lines: list[bytes] = []
            for record in batch:
                last = position_of(record)
                lines.append(encode_json(record_dict(spec, record, sync=True)) + b"\n")
            sent += len(batch)
            yield b"".join(lines)
            batch = await stream.next_batch()
        meta = {
            "next_cursor": encode_cursor(last) if last else None,
            "has_more": sent >= page.size,
            "records": sent,
        }
        yield encode_json({"_meta": meta}) + b"\n"
    finally:
        await asyncio.shield(_finish(request, stream, sent))


async def _finish(request: Request, stream: RowStream, sent: int) -> None:
    try:
        await stream.close()
    finally:
        await charge(request, sent)


def dataset_handler(spec: DatasetSpec) -> Handler:
    """Return the sync handler of one dataset."""

    async def handler(
        request: Request,
        updated_since: Annotated[datetime | None, Query()] = None,
        cursor: Annotated[str | None, Query()] = None,
        limit: Annotated[int | None, Query()] = None,
    ) -> Response:
        require_plan(spec, principal_of(request).plan.plan_id)
        access = access_of(request)
        ndjson = wants_ndjson(request.headers.get("accept"))
        size = page_limit(limit, ndjson=ndjson)
        position = decode_cursor(cursor) if cursor else None
        conditions = parse_filters(
            spec,
            request.query_params.multi_items(),
            await access.column_types(spec),
            SYNC_RESERVED,
        )
        window = SyncWindow(size, access.sync_lag_seconds, position, updated_since)
        query = sync_query(spec, window, conditions)
        if not ndjson:
            rows = await access.pool.fetch(query.sql, *query.args)
            await charge(request, len(rows))
            last = position_of(rows[-1]) if rows else position
            document = {
                "data": [record_dict(spec, row, sync=True) for row in rows],
                "next_cursor": encode_cursor(last) if last else None,
                "has_more": len(rows) >= size,
            }
            return Response(encode_json(document), media_type=JSON_TYPE)
        stream = await RowStream.open(access.pool, query)
        try:
            first = await stream.next_batch()
        except BaseException:
            await stream.close()
            raise
        body = _ndjson_lines(request, Page(spec, size, position), stream, first)
        return StreamingResponse(body, media_type=NDJSON_TYPE)

    return handler


def install_dataset_routes(app: FastAPI, registry: DatasetRegistry) -> None:
    """Add the sync route of every dataset in ``registry``."""
    for spec in registry:
        app.add_api_route(
            f"/v1/datasets/{spec.name}",
            dataset_handler(spec),
            methods=["GET"],
            name=f"sync_{spec.name}",
            operation_id=f"sync_{spec.name}",
            tags=["datasets"],
            summary=f"Sync {spec.name}",
            description=(
                f"Rows of {spec.name} in (updated_at, row_id) order, from a "
                f"cursor. Soft-deleted rows carry deleted_at. License: "
                f"{spec.license} Attribution: {spec.attribution}"
            ),
            response_model=None,
            responses=route_responses(spec, page="sync"),
            openapi_extra={"parameters": filter_parameters(spec)},
        )
