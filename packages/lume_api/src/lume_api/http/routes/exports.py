"""Backfill by file: ``/v1/datasets/{dataset}/snapshots`` and ``/v1/exports``.

A snapshot listing gives the latest full snapshot of a dataset and every
later delta, with signed URLs valid for ``expires_in`` seconds (the
``LUME_API_SIGNED_URL_SECONDS`` setting), then the ``updated_since`` to sync
from. ``POST /v1/exports`` queues a filtered export, counted against the
plan's monthly exports; ``GET /v1/exports/{id}`` shows its status and, once
complete, its files. The export is queued once its row is committed; waking a
worker through Redis is best effort, since workers also look for exports left
waiting. Both refuse datasets the registry does not mark
``redistributable``. Lake calls block, so they run in a worker thread.
"""

import asyncio
import logging
from collections.abc import Awaitable, Callable
from http import HTTPStatus
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import Response
from lume_datasets.registry import DatasetRegistry, DatasetSpec
from pydantic import BaseModel, ConfigDict, Field

from lume_api.core.errors import PROBLEM_CONTENT_TYPE
from lume_api.core.exports import (
    ExportFormat,
    ExportRequest,
    Exports,
    create_export,
    export_not_found,
    find_export,
    job_document,
    require_exports,
    require_redistributable,
    require_snapshots,
    snapshot_listing,
)
from lume_api.core.query import encode_json, invalid, parse_filters, require_plan
from lume_api.http.app import principal_of
from lume_api.http.openapi import PROBLEM, SCHEMAS
from lume_api.http.routes.datasets import JSON_TYPE, access_of

EXPORTS_PATH = "/v1/exports"
_LOG = logging.getLogger(__name__)
FilterValue = str | int | float | bool
Handler = Callable[..., Awaitable[Response]]
NO_RESERVED: frozenset[str] = frozenset()
SNAPSHOT_ERRORS = {
    "401": "Missing, malformed, unknown or revoked API key.",
    "402": "The monthly records quota is spent.",
    "403": "The plan lacks snapshots or the dataset, or the dataset is not "
    "redistributable.",
    "429": "Rate limit exceeded; see Retry-After.",
    "503": "This server has no lake to serve files from.",
}
CREATE_ERRORS = {
    **SNAPSHOT_ERRORS,
    "402": "The monthly records or exports quota is spent.",
    "403": "The plan lacks exports or the dataset, or the dataset is not "
    "redistributable.",
    "422": "Unknown dataset or filter, or a filter value of the wrong type.",
}
STATUS_ERRORS = {
    "401": SNAPSHOT_ERRORS["401"],
    "402": SNAPSHOT_ERRORS["402"],
    "404": "No export with this id for this account.",
    "503": "The export is complete but this server has no lake to sign its files.",
    "429": SNAPSHOT_ERRORS["429"],
}


class ExportBody(BaseModel):
    """What to export: a dataset, its registry filters and a file format."""

    model_config = ConfigDict(extra="forbid")

    dataset: str
    format: ExportFormat = "parquet"
    filters: dict[str, FilterValue] = Field(
        default_factory=dict[str, FilterValue],
        description="Registry filters, as in the sync route: f, f__gte, f__lte.",
    )


class FileModel(BaseModel):
    """One file to download."""

    name: str
    rows: int
    bytes: int
    url: str


class SnapshotModel(BaseModel):
    """One snapshot: full, or a delta since the snapshot before it."""

    kind: str
    snapshot_at: str
    since: str | None
    format: str
    compression: str
    row_count: int
    tombstone_count: int
    files: list[FileModel]


class SnapshotListModel(BaseModel):
    """The latest full snapshot and later deltas, and where sync resumes."""

    dataset: str
    primary_key: list[str]
    license: str
    attribution: str
    expires_in: int
    snapshots: list[SnapshotModel]
    sync_updated_since: str | None


class ExportJobModel(BaseModel):
    """An export: its request, status and, once complete, its files."""

    id: str
    dataset: str
    format: ExportFormat
    filters: dict[str, str]
    status: str
    created_at: str
    started_at: str | None
    finished_at: str | None
    as_of: str | None
    row_count: int | None
    files: list[FileModel]
    expires_in: int | None
    error: str | None


def exports_of(request: Request) -> Exports:
    """Return the exports state of the application serving the request."""
    exports: Exports = request.app.state.exports
    return exports


def _responses(
    status: int, model: type[BaseModel], errors: dict[str, str]
) -> dict[int | str, Any]:
    problem = {PROBLEM_CONTENT_TYPE: {"schema": {"$ref": f"{SCHEMAS}{PROBLEM}"}}}
    responses: dict[int | str, Any] = {
        status: {"model": model, "description": model.__doc__ or ""}
    }
    for code, detail in errors.items():
        responses[code] = {"description": detail, "content": problem}
    return responses


def _json(document: object, status: int = HTTPStatus.OK, **headers: str) -> Response:
    return Response(
        encode_json(document), status_code=status, media_type=JSON_TYPE, headers=headers
    )


def snapshots_handler(spec: DatasetSpec) -> Handler:
    """Return the snapshot listing handler of one dataset."""

    async def handler(request: Request) -> Response:
        plan = principal_of(request).plan
        require_plan(spec, plan.tier)
        require_snapshots(plan)
        require_redistributable(spec)
        exports = exports_of(request)
        lake = exports.lake()
        document = await asyncio.to_thread(
            snapshot_listing, lake, exports.root, spec, exports.url_seconds
        )
        return _json(document)

    return handler


def _spec(registry: DatasetRegistry, name: str) -> DatasetSpec:
    try:
        return registry.get(name)
    except KeyError as error:
        msg = f"Unknown dataset {name!r}."
        raise invalid(msg, datasets=registry.names()) from error


def _text(value: FilterValue) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


async def _wake_worker(exports: Exports, export_id: str) -> None:
    try:
        await exports.queue.push(export_id)
    except Exception:
        _LOG.exception("could not queue export %s; a worker will find it", export_id)


def create_handler(registry: DatasetRegistry) -> Handler:
    """Return the handler that queues an export."""

    async def create(request: Request, body: ExportBody) -> Response:
        principal = principal_of(request)
        spec = _spec(registry, body.dataset)
        require_redistributable(spec)
        require_plan(spec, principal.plan.tier)
        require_exports(principal.plan)
        filters = tuple((name, _text(value)) for name, value in body.filters.items())
        types = await access_of(request).column_types(spec)
        parse_filters(spec, filters, types, NO_RESERVED)
        exports = exports_of(request)
        lake = exports.lake()
        job = await create_export(
            exports.pool, principal, ExportRequest(spec, body.format, filters), exports
        )
        await _wake_worker(exports, job.id)
        document = job_document(job, lake, exports.root, exports.url_seconds)
        return _json(document, HTTPStatus.ACCEPTED, Location=f"{EXPORTS_PATH}/{job.id}")

    return create


async def show_export(request: Request, export_id: str) -> Response:
    """Return an export of the caller's account."""
    exports = exports_of(request)
    job = await find_export(exports.pool, export_id)
    if job is None or job.account_id != principal_of(request).account_id:
        raise export_not_found(export_id)
    document = await asyncio.to_thread(
        job_document, job, exports.store, exports.root, exports.url_seconds
    )
    return _json(document)


def install_export_routes(app: FastAPI, registry: DatasetRegistry) -> None:
    """Add the snapshot route of every dataset, and the export routes."""
    for spec in registry:
        app.add_api_route(
            f"/v1/datasets/{spec.name}/snapshots",
            snapshots_handler(spec),
            methods=["GET"],
            name=f"snapshots_{spec.name}",
            operation_id=f"snapshots_{spec.name}",
            tags=["snapshots"],
            summary=f"Snapshots of {spec.name}",
            description=(
                f"The latest full snapshot of {spec.name} and every later delta, "
                "as zstd Parquet files with signed URLs valid for expires_in "
                "seconds. Upsert them "
                "in order by the primary key, then sync with updated_since set to "
                "sync_updated_since. Plans with snapshots only; datasets marked "
                f"redistributable only. License: {spec.license} "
                f"Attribution: {spec.attribution}"
            ),
            response_model=None,
            responses=_responses(HTTPStatus.OK, SnapshotListModel, SNAPSHOT_ERRORS),
        )
    app.add_api_route(
        EXPORTS_PATH,
        create_handler(registry),
        methods=["POST"],
        name="create_export",
        operation_id="create_export",
        tags=["exports"],
        summary="Queue an export",
        description=(
            "Export the live rows of a redistributable dataset that match the "
            "filters, as zstd Parquet or gzip NDJSON. Counts against the plan's "
            "monthly exports. Poll the Location until status is complete."
        ),
        status_code=HTTPStatus.ACCEPTED,
        response_model=None,
        responses=_responses(HTTPStatus.ACCEPTED, ExportJobModel, CREATE_ERRORS),
    )
    app.add_api_route(
        f"{EXPORTS_PATH}/{{export_id}}",
        show_export,
        methods=["GET"],
        name="show_export",
        operation_id="show_export",
        tags=["exports"],
        summary="Show an export",
        description="Status of an export and, once complete, signed file URLs.",
        response_model=None,
        responses=_responses(HTTPStatus.OK, ExportJobModel, STATUS_ERRORS),
    )
