"""``describe_dataset``: one dataset of the catalog, its hot window and example.

The fields, types, filters, licence and routes are the ones ``search_catalog``
returns for the dataset; the hot window comes from the registry. The example
is the dataset's REST path with a filter on its first registry filter, and the
``query_dataset`` arguments that ask for the same rows. An unknown name is a
tool error that lists the valid names.
"""

import re
from collections.abc import Awaitable, Callable
from urllib.parse import urlencode

from foz_datasets.registry import DatasetRegistry
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel

from foz_api.core.catalog import Catalog, CatalogDataset, JsonType
from foz_api.core.query import DEFAULT_LIMIT
from foz_api.mcp.tools.search_catalog import CatalogReader

NAME = "describe_dataset"
TITLE = "Describe a dataset"
DESCRIPTION = (
    "Describe one Foz Data dataset by name: its fields with JSON types, filters, "
    "keys, minimum plan, sources, licence, attribution, REST routes, hot window "
    "(the recent slice kept served, or null) and an example query with its REST "
    "path and the equivalent query_dataset arguments. Returns no rows."
)
DATASET_PATH = "/v1/datasets/{name}"
EXAMPLE_NUMBER = "1"
EXAMPLE_BOOLEAN = "true"
EXAMPLE_DATE = "2026-01-01"
EXAMPLE_TEXT = "example"
TEMPORAL_COLUMN = re.compile(r"[a-z][a-z0-9_]*_(at|date)")


class HotWindowInfo(BaseModel):
    """The recent slice of a dataset that stays served and hot."""

    column: str
    months: int
    null_is_hot: bool


class Example(BaseModel):
    """A REST path and the equivalent ``query_dataset`` arguments."""

    rest_path: str
    query_dataset: dict[str, object]


class DatasetDescription(CatalogDataset):
    """A catalog entry with its hot window and an example query."""

    hot_window: HotWindowInfo | None
    example: Example


def example_value(column: str, json_type: JsonType | None) -> str:
    """Return a sample filter value for ``column`` of the given JSON type."""
    if json_type in ("integer", "number"):
        return EXAMPLE_NUMBER
    if json_type == "boolean":
        return EXAMPLE_BOOLEAN
    if TEMPORAL_COLUMN.fullmatch(column):
        return EXAMPLE_DATE
    return EXAMPLE_TEXT


def example_of(dataset: CatalogDataset) -> Example:
    """Return the example query of a dataset: its first filter, if it has one."""
    path = DATASET_PATH.format(name=dataset.name)
    types: dict[str, JsonType | None] = {
        field.name: field.type for field in dataset.fields
    }
    filters = {
        column: example_value(column, types.get(column))
        for column in dataset.filters[:1]
    }
    rest_path = f"{path}?{urlencode(filters)}" if filters else path
    return Example(
        rest_path=rest_path,
        query_dataset={
            "name": dataset.name,
            "filters": filters,
            "limit": DEFAULT_LIMIT,
        },
    )


def describe(
    catalog: Catalog, registry: DatasetRegistry, name: str
) -> DatasetDescription:
    """Return the description of the dataset called ``name``, a ToolError if unknown."""
    by_name = {dataset.name: dataset for dataset in catalog.data}
    if name not in by_name:
        valid = ", ".join(registry.names())
        msg = f"Unknown dataset {name!r}. Valid names: {valid}."
        raise ToolError(msg)
    dataset = by_name[name]
    spec = registry.get(name)
    hot = spec.hot_window
    hot_window = (
        HotWindowInfo(column=hot.column, months=hot.months, null_is_hot=hot.null_is_hot)
        if hot is not None
        else None
    )
    return DatasetDescription(
        **dataset.model_dump(), hot_window=hot_window, example=example_of(dataset)
    )


def describe_dataset_tool(
    read: CatalogReader, registry: DatasetRegistry
) -> Callable[[str], Awaitable[DatasetDescription]]:
    """Return the ``describe_dataset`` tool over a catalog reader and the registry."""

    async def describe_dataset(name: str) -> DatasetDescription:
        return describe(await read(), registry, name)

    return describe_dataset
