"""The MCP tools: one module per tool, registered here.

Tools read data through ``foz_api.core`` and ``foz_datasets``; they never
import the HTTP routes (``.importlinter`` contract ``api-mcp-tools-boundary``).
What a tool needs from the running API arrives in :class:`ToolDeps`.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

from foz_datasets.registry import DatasetRegistry
from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

from foz_api.core.metering import utc_now
from foz_api.core.routing import SyncFeeds
from foz_api.mcp.tools import (
    describe_dataset,
    get_company,
    query_dataset,
    search_catalog,
)
from foz_api.mcp.tools.describe_dataset import ColumnTypesReader
from foz_api.mcp.tools.get_company import CallerReader
from foz_api.mcp.tools.search_catalog import CatalogReader


@dataclass(frozen=True)
class ToolDeps:
    """What tools read from the running API."""

    catalog: CatalogReader
    column_types: ColumnTypesReader
    registry: DatasetRegistry
    zone: ZoneInfo
    caller: CallerReader
    feeds: Callable[[], SyncFeeds]
    now: Callable[[], datetime] = utc_now


@dataclass(frozen=True)
class ToolSpec:
    """A tool: its name, title, description, how to build it and its datasets.

    A tool with ``requires`` is registered only when the registry has them all.
    """

    name: str
    title: str
    description: str
    build: Callable[[ToolDeps], Callable[..., Any]]
    read_only: bool = True
    requires: tuple[str, ...] = ()


TOOLS: tuple[ToolSpec, ...] = (
    ToolSpec(
        search_catalog.NAME,
        search_catalog.TITLE,
        search_catalog.DESCRIPTION,
        lambda deps: search_catalog.search_catalog_tool(deps.catalog),
    ),
    ToolSpec(
        describe_dataset.NAME,
        describe_dataset.TITLE,
        describe_dataset.DESCRIPTION,
        lambda deps: describe_dataset.describe_dataset_tool(
            deps.catalog,
            deps.column_types,
            deps.registry,
            deps.now,
            deps.zone,
        ),
    ),
    ToolSpec(
        get_company.NAME,
        get_company.TITLE,
        get_company.DESCRIPTION,
        lambda deps: get_company.get_company_tool(deps.caller, deps.registry),
        requires=get_company.REQUIRES,
    ),
    ToolSpec(
        query_dataset.NAME,
        query_dataset.TITLE,
        query_dataset.DESCRIPTION,
        lambda deps: query_dataset.query_dataset_tool(
            deps.caller, deps.feeds, deps.registry
        ),
    ),
)


def registered_tools(registry: DatasetRegistry) -> tuple[ToolSpec, ...]:
    """Return the tools of :data:`TOOLS` whose datasets the registry has."""
    names = set(registry.names())
    return tuple(spec for spec in TOOLS if names.issuperset(spec.requires))


def register_tools(server: MCPServer, deps: ToolDeps) -> None:
    """Add every tool of :data:`TOOLS` whose datasets the registry has to ``server``."""
    for spec in registered_tools(deps.registry):
        server.add_tool(
            spec.build(deps),
            name=spec.name,
            title=spec.title,
            description=spec.description,
            annotations=ToolAnnotations(
                read_only_hint=spec.read_only, open_world_hint=False
            ),
        )
