"""The MCP server at ``/mcp``: streamable HTTP, stateless, JSON responses.

The SDK's route is added to the API application after its other routes, so
``AccessMiddleware`` admits every MCP request like a REST one: a missing or bad
``Authorization: Bearer <key>`` gets a 401 problem document, an empty token
bucket a 429, and each HTTP request takes one token. Like ``/v1/catalog``,
``/mcp`` is exempt from the records quota check, so a client with a spent
quota can still initialize, list tools and search the catalog; tools that
return rows meter and enforce the quota themselves. The server is stateless,
so every tool call is its own HTTP request and its key is checked again. No
SDK ``AuthSettings`` are set: clients are not sent to an OAuth flow. DNS
rebinding protection is off because every request needs a key a browser page
cannot know.

The SDK session manager runs inside the API's own lifespan, so it stops before
the connections close and a failing shutdown raises its own error.
"""

import contextlib
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from typing import Any
from zoneinfo import ZoneInfo

from fastapi import FastAPI, Request
from foz_datasets.registry import DatasetRegistry
from mcp.server.mcpserver import Context, MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings

from foz_api.core.catalog import Catalog, build_catalog
from foz_api.core.query import DatasetAccess
from foz_api.core.routing import SyncFeeds
from foz_api.http.app import MCP_PATH, principal_of, services_of
from foz_api.http.routes.catalog import routes_of
from foz_api.mcp.tools import (
    ToolDeps,
    ToolSpec,
    register_tools,
    registered_tools,
    search_catalog,
)
from foz_api.mcp.tools.describe_dataset import ColumnTypesReader
from foz_api.mcp.tools.get_company import Caller, CallerReader
from foz_api.mcp.tools.search_catalog import CatalogReader

SERVER_NAME = "foz-data"
SERVER_TITLE = "Foz Data"
INTRODUCTION = (
    "Foz Data serves Brazilian public procurement data. "
    f"Start with {search_catalog.NAME} to find a dataset, then read its fields, "
    "filters and REST routes."
)
STATE_KEY = "mcp"


def summary_of(spec: ToolSpec) -> str:
    """Return the first sentence of the description of ``spec``."""
    return spec.description.split(". ", maxsplit=1)[0].rstrip(".") + "."


def build_instructions(specs: Sequence[ToolSpec]) -> str:
    """Return the server instructions: the introduction and one line per tool."""
    lines = [f"- {spec.name}: {summary_of(spec)}" for spec in specs]
    return "\n".join([INTRODUCTION, "", "Tools:", *lines])


def app_catalog(app: FastAPI, registry: DatasetRegistry) -> CatalogReader:
    """Return a reader of the catalog ``GET /v1/catalog`` serves on ``app``."""

    async def read() -> Catalog:
        access: DatasetAccess = app.state.datasets
        types = await access.all_column_types()
        routes = {spec.name: routes_of(app, spec) for spec in registry}
        return build_catalog(registry, types, routes)

    return read


def app_column_types(app: FastAPI) -> ColumnTypesReader:
    """Return a reader of the SQL column types of every dataset of ``app``."""

    async def read() -> Mapping[str, Mapping[str, str]]:
        access: DatasetAccess = app.state.datasets
        return await access.all_column_types()

    return read


def app_caller(app: FastAPI) -> CallerReader:
    """Return a reader of the account, meter and datasets behind a tool call."""

    def read(ctx: Context[Any, Request]) -> Caller:
        request = ctx.request_context.request
        if request is None:
            msg = "This tool needs an HTTP request."
            raise ToolError(msg)
        access: DatasetAccess = app.state.datasets
        return Caller(principal_of(request), services_of(request).meter, access)

    return read


def app_feeds(app: FastAPI) -> Callable[[], SyncFeeds]:
    """Return a reader of the sync feeds the dataset routes of ``app`` use."""

    def read() -> SyncFeeds:
        feeds: SyncFeeds = app.state.feeds
        return feeds

    return read


def build_server(deps: ToolDeps) -> MCPServer:
    """Return the MCP server with every tool registered."""
    server: MCPServer = MCPServer(
        name=SERVER_NAME,
        title=SERVER_TITLE,
        instructions=build_instructions(registered_tools(deps.registry)),
    )
    register_tools(server, deps)
    return server


def install_mcp(
    app: FastAPI,
    catalog: CatalogReader,
    registry: DatasetRegistry,
    column_types: ColumnTypesReader,
    zone: ZoneInfo,
) -> MCPServer:
    """Serve the MCP server at ``/mcp`` on ``app`` and run it in its lifespan."""
    server = build_server(
        ToolDeps(
            catalog=catalog,
            column_types=column_types,
            registry=registry,
            zone=zone,
            caller=app_caller(app),
            feeds=app_feeds(app),
        )
    )
    sdk_app = server.streamable_http_app(
        streamable_http_path=MCP_PATH,
        stateless_http=True,
        json_response=True,
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False
        ),
    )
    app.router.routes.extend(sdk_app.routes)
    previous = app.router.lifespan_context

    @contextlib.asynccontextmanager
    async def lifespan(host: Any) -> AsyncGenerator[None]:
        async with previous(host), server.session_manager.run():
            yield

    app.router.lifespan_context = lifespan
    setattr(app.state, STATE_KEY, server)
    return server
