"""``GET /v1/datasets/{dataset}``: one sync route per dataset in the registry.

The handler is the same for every dataset; only the registry entry differs.
JSON pages hold up to 1,000 rows. With ``Accept: application/x-ndjson`` a page
holds up to 50,000 rows and is streamed from a server-side cursor: one row per
line, then a last line ``{"_meta": {"next_cursor": ..., "has_more": ...,
"records": ..., "coverage": ...}}``. Records metered are the rows actually sent.

:mod:`foz_api.core.routing` picks the store: Postgres for the recent feed, the
history store for the full one. ``coverage`` says which one answered and whether
older rows may be missing. A page of the full feed holds up to 10,000 rows in
NDJSON and is read before the response starts, so a failure of the history store
is an error status that meters nothing, in both formats. Such a page takes a place
in ``SyncFeeds.held`` before it is read and gives it back when the response ends.
"""

import asyncio
import contextlib
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated, Any, cast

from fastapi import FastAPI, Query, Request
from fastapi.responses import Response, StreamingResponse
from foz_datasets.registry import DatasetRegistry, DatasetSpec
from starlette.types import Receive, Scope, Send

from foz_api.core.query import (
    MAX_NDJSON_LIMIT,
    NDJSON_TYPE,
    PREFETCH,
    Cursor,
    DatasetAccess,
    RowStream,
    decode_cursor,
    encode_cursor,
    encode_json,
    page_limit,
    parse_filters,
    record_dict,
    require_plan,
    sync_query,
    wants_ndjson,
)
from foz_api.core.query import Query as SqlQuery
from foz_api.core.routing import MAX_FULL_LIMIT, Route, SyncFeeds, SyncRequest
from foz_api.http.app import charge, principal_of, services_of
from foz_api.http.openapi import coverage_note, filter_parameters, route_responses

SYNC_RESERVED = frozenset({"updated_since", "cursor", "limit", "history"})
JSON_TYPE = "application/json"
Handler = Callable[..., Awaitable[Response]]
Batches = AsyncGenerator[list[dict[str, Any]]]
HISTORY_DESCRIPTION = (
    "Read the full dataset, history included, instead of only the recent rows. "
    "Needs a plan with history. Start without a cursor; later pages keep it."
)


def access_of(request: Request) -> DatasetAccess:
    """Return the dataset access of the application serving the request."""
    access: DatasetAccess = request.app.state.datasets
    return access


def feeds_of(request: Request) -> SyncFeeds:
    """Return the sync feeds of the application serving the request."""
    feeds: SyncFeeds = request.app.state.feeds
    return feeds


class ClosingStream(StreamingResponse):
    """A streaming response that closes its body however sending ends.

    A client that disconnects makes ``send`` fail or the task be cancelled; the
    body generator would then wait for the garbage collector to release its
    connection and stream slot. ``release`` runs when the response ends, even if
    its body never started.
    """

    def __init__(
        self, body: AsyncIterator[bytes], release: Callable[[], None] | None = None
    ) -> None:
        """Stream ``body`` as NDJSON."""
        super().__init__(body, media_type=NDJSON_TYPE)
        self._release = release

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Send the response, then release what it held."""
        try:
            await super().__call__(scope, receive, send)
        finally:
            if self._release is not None:
                self._release()

    async def stream_response(self, send: Send) -> None:
        """Send the body, then close its generator, even if sending failed."""
        try:
            await super().stream_response(send)
        finally:
            body = cast("AsyncGenerator[bytes]", self.body_iterator)
            await asyncio.shield(body.aclose())


@dataclass(frozen=True)
class Page:
    """A sync page being streamed: its route and size, and where it started.

    ``end`` is the position after the page, when it is known before sending.
    """

    route: Route
    size: int
    start: Cursor | None
    end: Cursor | None = None


async def _hot_batches(
    access: DatasetAccess, spec: DatasetSpec, query: SqlQuery
) -> Batches:
    async with access.stream_slot():
        stream = await RowStream.open(
            access.pool, query, access.acquire_timeout_seconds
        )
        try:
            while batch := await stream.next_batch():
                yield [record_dict(spec, record, sync=True) for record in batch]
        finally:
            await asyncio.shield(stream.close())


async def _held_batches(rows: list[dict[str, Any]]) -> Batches:
    for start in range(0, len(rows), PREFETCH):
        yield rows[start : start + PREFETCH]


async def _ndjson_lines(
    request: Request, page: Page, batches: Batches
) -> AsyncIterator[bytes]:
    sent = 0
    last = page.start
    try:
        async with contextlib.aclosing(batches):
            async for batch in batches:
                final = batch[-1]
                last = Cursor(
                    final["updated_at"], int(final["row_id"]), full=page.route.full
                )
                sent += len(batch)
                yield b"".join(encode_json(row) + b"\n" for row in batch)
        position = page.end or last
        meta = {
            "next_cursor": encode_cursor(position) if position else None,
            "has_more": sent >= page.size,
            "records": sent,
            "coverage": page.route.coverage.document(),
        }
        yield encode_json({"_meta": meta}) + b"\n"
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
        history: Annotated[bool, Query(description=HISTORY_DESCRIPTION)] = False,
    ) -> Response:
        principal = principal_of(request)
        require_plan(spec, principal.plan.tier)
        access, feeds = access_of(request), feeds_of(request)
        ndjson = wants_ndjson(request.headers.get("accept"))
        if updated_since is not None and updated_since.tzinfo is None:
            updated_since = updated_since.replace(tzinfo=UTC)
        position = decode_cursor(cursor) if cursor else None
        conditions = parse_filters(
            spec,
            request.query_params.multi_items(),
            await access.column_types(spec),
            SYNC_RESERVED,
        )
        asked = SyncRequest(spec, conditions, position, updated_since, history)
        route = feeds.route(asked, history=principal.plan.history)
        maximum = MAX_FULL_LIMIT if route.full else MAX_NDJSON_LIMIT
        wanted = page_limit(limit, ndjson=ndjson, ndjson_maximum=maximum)
        size = await within_quota(request, wanted)
        route = await feeds.resolve(route)
        if ndjson and not route.cold:
            access.check_stream_capacity()
            query = sync_query(spec, feeds.window(route, size), conditions)
            batches = _hot_batches(access, spec, query)
            lines = _ndjson_lines(request, Page(route, size, position), batches)
            return ClosingStream(lines)
        if ndjson:
            release = feeds.held.take(access.retry_after_seconds)
            try:
                found = await feeds.page(route, size, principal.account_id)
            except BaseException:
                release()
                raise
            page = Page(route, size, position, found.position)
            lines = _ndjson_lines(request, page, _held_batches(found.rows))
            return ClosingStream(lines, release)
        found = await feeds.page(route, size, principal.account_id)
        await charge(request, len(found.rows))
        document = {
            "data": found.rows,
            "next_cursor": encode_cursor(found.position) if found.position else None,
            "has_more": len(found.rows) >= size,
            "coverage": route.coverage.document(),
        }
        return Response(encode_json(document), media_type=JSON_TYPE)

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
                f"cursor. Soft-deleted rows carry deleted_at. "
                f"{coverage_note(spec)}License: "
                f"{spec.license} Attribution: {spec.attribution}"
            ),
            response_model=None,
            responses=route_responses(spec, page="sync"),
            openapi_extra={"parameters": filter_parameters(spec)},
        )
