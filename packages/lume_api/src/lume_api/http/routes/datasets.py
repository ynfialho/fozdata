"""``GET /v1/datasets/{dataset}``: one sync route per dataset in the registry.

The handler is the same for every dataset; only the registry entry differs.
JSON pages hold up to 1,000 rows. With ``Accept: application/x-ndjson`` a page
holds up to 50,000 rows and is streamed from a server-side cursor: one row per
line, then a last line ``{"_meta": {"next_cursor": ..., "has_more": ...,
"records": ...}}``. Records metered are the rows actually sent.
"""

import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, cast

from fastapi import FastAPI, Query, Request
from fastapi.responses import Response, StreamingResponse
from lume_datasets.registry import DatasetRegistry, DatasetSpec
from starlette.types import Send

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
from lume_api.core.query import Query as SqlQuery
from lume_api.http.app import charge, principal_of, services_of
from lume_api.http.openapi import filter_parameters, route_responses

SYNC_RESERVED = frozenset({"updated_since", "cursor", "limit"})
JSON_TYPE = "application/json"
Handler = Callable[..., Awaitable[Response]]


def access_of(request: Request) -> DatasetAccess:
    """Return the dataset access of the application serving the request."""
    access: DatasetAccess = request.app.state.datasets
    return access


class ClosingStream(StreamingResponse):
    """A streaming response that closes its body however sending ends.

    A client that disconnects makes ``send`` fail or the task be cancelled; the
    body generator would then wait for the garbage collector to release its
    connection and stream slot.
    """

    async def stream_response(self, send: Send) -> None:
        """Send the body, then close its generator, even if sending failed."""
        try:
            await super().stream_response(send)
        finally:
            body = cast("AsyncGenerator[bytes]", self.body_iterator)
            await asyncio.shield(body.aclose())


@dataclass(frozen=True)
class Page:
    """A sync page being streamed: what it is, and where it started."""

    spec: DatasetSpec
    size: int
    start: Cursor | None


async def _ndjson_lines(
    request: Request, page: Page, access: DatasetAccess, query: SqlQuery
) -> AsyncIterator[bytes]:
    spec = page.spec
    sent = 0
    last = page.start
    try:
        async with access.stream_slot():
            stream = await RowStream.open(
                access.pool, query, access.acquire_timeout_seconds
            )
            try:
                while batch := await stream.next_batch():
                    lines: list[bytes] = []
                    for record in batch:
                        last = position_of(record)
                        row = record_dict(spec, record, sync=True)
                        lines.append(encode_json(row) + b"\n")
                    sent += len(batch)
                    yield b"".join(lines)
                meta = {
                    "next_cursor": encode_cursor(last) if last else None,
                    "has_more": sent >= page.size,
                    "records": sent,
                }
                yield encode_json({"_meta": meta}) + b"\n"
            finally:
                await asyncio.shield(stream.close())
    finally:
        await asyncio.shield(charge(request, sent))


async def within_quota(request: Request, size: int) -> int:
    """Return ``size``, or what is left of the month's quota if that is less."""
    usage = await services_of(request).meter.usage(principal_of(request))
    remaining = usage.remaining
    return size if remaining is None else max(1, min(size, remaining))


def dataset_handler(spec: DatasetSpec) -> Handler:
    """Return the sync handler of one dataset."""

    async def handler(
        request: Request,
        updated_since: Annotated[datetime | None, Query()] = None,
        cursor: Annotated[str | None, Query()] = None,
        limit: Annotated[int | None, Query()] = None,
    ) -> Response:
        require_plan(spec, principal_of(request).plan.tier)
        access = access_of(request)
        ndjson = wants_ndjson(request.headers.get("accept"))
        size = await within_quota(request, page_limit(limit, ndjson=ndjson))
        if updated_since is not None and updated_since.tzinfo is None:
            updated_since = updated_since.replace(tzinfo=UTC)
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
        access.check_stream_capacity()
        body = _ndjson_lines(request, Page(spec, size, position), access, query)
        return ClosingStream(body, media_type=NDJSON_TYPE)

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
