"""The running API: access control, ``/v1/me``, catalog, dataset, export, MCP.

Run it with ``uvicorn foz_api.http.server:create_app_from_settings --factory``.
``python -m foz_api.http.server api/openapi.json`` exports the OpenAPI document
(``--check`` compares instead of writing).
"""

import argparse
import asyncio
import contextlib
import json
import sys
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path

from fastapi import FastAPI
from foz_common.clock import zone_of
from foz_common.settings import Settings
from foz_datasets.registry import DatasetRegistry, load_registry
from foz_lake import LakeClient

from foz_api.core.cold import ColdReader
from foz_api.core.exports import ExportQueue, Exports, Lease, SnapshotStore
from foz_api.core.query import DatasetAccess
from foz_api.core.routing import SyncFeeds
from foz_api.http.app import (
    build_services,
    close_connections,
    create_app,
    flush_forever,
    open_connections,
)
from foz_api.http.openapi import install_openapi
from foz_api.http.routes.catalog import install_catalog_routes
from foz_api.http.routes.companies import install_company_routes
from foz_api.http.routes.datasets import install_dataset_routes
from foz_api.http.routes.exports import install_export_routes
from foz_api.mcp.server import app_catalog, app_column_types, install_mcp
from foz_api.settings import ApiSettings


def install_routes(app: FastAPI, registry: DatasetRegistry) -> None:
    """Add every route of ``registry``, its OpenAPI and, last, the MCP server."""
    install_catalog_routes(app, registry)
    install_dataset_routes(app, registry)
    install_company_routes(app, registry)
    install_export_routes(app, registry)
    install_openapi(app, registry)
    install_mcp(
        app,
        app_catalog(app, registry),
        registry,
        app_column_types(app),
        zone_of(Settings.load().timezone),
    )


def create_documented_app(registry: DatasetRegistry | None = None) -> FastAPI:
    """Return the application without connections, to read its OpenAPI."""
    app = create_app()
    install_routes(app, registry or load_registry())
    return app


def lake_or_none(settings: Settings) -> SnapshotStore | None:
    """Return the lake files are served from, or None without lake credentials."""
    try:
        return LakeClient.from_settings(settings)
    except ValueError:
        return None


def create_app_from_settings() -> FastAPI:
    """Return the API configured by ``FOZ_*`` and ``FOZ_API_*`` settings."""
    settings = Settings.load()
    api = ApiSettings.load()
    registry = load_registry()

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        connections = await open_connections(settings, api)
        services = build_services(connections, settings, api)
        app.state.services = services
        app.state.connections = connections
        access = DatasetAccess(
            connections.pool,
            registry,
            api.sync_lag_seconds,
            api.max_streams,
            api.acquire_timeout_seconds,
            api.stream_retry_after_seconds,
        )
        cold = ColdReader(settings)
        app.state.datasets = access
        app.state.feeds = SyncFeeds(
            access, cold, zone_of(settings.timezone), api.upgrade_url
        )
        app.state.exports = Exports(
            connections.pool,
            ExportQueue(connections.redis, api.redis_prefix),
            lake_or_none(settings),
            api.exports_root,
            settings.timezone,
            api.upgrade_url,
            api.signed_url_seconds,
            Lease(api.export_lease_seconds, api.export_max_attempts),
        )
        stop = asyncio.Event()
        flusher = asyncio.create_task(
            flush_forever(services.meter, api.flush_interval_seconds, stop)
        )
        try:
            yield
        finally:
            stop.set()
            try:
                await flusher
            finally:
                try:
                    await cold.close()
                finally:
                    await close_connections(connections, services.meter)

    app = create_app(lifespan=lifespan, problem_base=api.problem_base)
    install_routes(app, registry)
    return app


def openapi_text(registry: DatasetRegistry | None = None) -> str:
    """Return the OpenAPI document as the text ``api/openapi.json`` holds."""
    document = create_documented_app(registry).openapi()
    return json.dumps(document, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    """Write the OpenAPI document to a file, or with ``--check`` compare it."""
    parser = argparse.ArgumentParser(description="Export the OpenAPI document.")
    parser.add_argument("path", type=Path, help="Where the document is written.")
    parser.add_argument("--check", action="store_true", help="Fail if it differs.")
    args = parser.parse_args(argv)
    text = openapi_text()
    if args.check:
        current = args.path.read_text("utf-8") if args.path.exists() else ""
        if current != text:
            sys.stderr.write(f"{args.path} is stale; regenerate it.\n")
            return 1
        return 0
    args.path.parent.mkdir(parents=True, exist_ok=True)
    args.path.write_text(text, "utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
