"""``describe_dataset``: one dataset of the catalog, its hot window and an example path.

The fields, types, filters, licence and routes are the ones ``search_catalog``
returns for the dataset; the hot window comes from the registry. The example
is the dataset's REST path: a filter on its first filter whose SQL column type
is known, with a sample value of that type, and ``limit``. A temporal filter
is a lower bound (``__gte``) at the start of the hot window, or 30 days back
when the dataset has none. An unknown name is a tool error listing the valid
names.
"""

from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta, tzinfo
from urllib.parse import urlencode

from foz_common.clock import local_date
from foz_datasets.registry import DatasetRegistry, DatasetSpec
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel

from foz_api.core.catalog import Catalog, CatalogDataset
from foz_api.core.query import DEFAULT_LIMIT
from foz_api.mcp.tools.arguments import ToolArguments
from foz_api.mcp.tools.search_catalog import CatalogReader

NAME = "describe_dataset"
TITLE = "Describe a dataset"
DESCRIPTION = (
    "Describe one Foz Data dataset by name: its fields with JSON types, filters, "
    "keys, minimum plan, sources, licence, attribution, REST routes, hot window "
    "(the recent slice kept served, or null) and an example REST path. Returns "
    "no rows."
)
DATASET_PATH = "/v1/datasets/{name}"
RECENT_DAYS = 30
ColumnTypes = Mapping[str, Mapping[str, str]]
ColumnTypesReader = Callable[[], Awaitable[ColumnTypes]]
INTEGER_TYPES = frozenset({"smallint", "integer", "bigint"})
DECIMAL_TYPES = frozenset({"numeric", "real", "double precision"})
TEXT_TYPES = frozenset({"text", "character varying", "character"})
DATE_TYPE = "date"
TIMESTAMP_TYPES = frozenset({"timestamp with time zone", "timestamp without time zone"})
BOOLEAN_TYPE = "boolean"
SAMPLE_INTEGER = "1"
SAMPLE_DECIMAL = "1.5"
SAMPLE_BOOLEAN = "true"
SAMPLE_TEXT = "example"
SAMPLE_CNPJ = "11222333000181"


class Arguments(ToolArguments):
    """The dataset to describe."""

    name: str


@dataclass(frozen=True)
class Moment:
    """An instant and the timezone whose calendar it is read in."""

    at: datetime
    zone: tzinfo


class HotWindowInfo(BaseModel):
    """The recent slice of a dataset that stays served and hot."""

    column: str
    months: int
    null_is_hot: bool


class DatasetDescription(CatalogDataset):
    """A catalog entry with its hot window and an example REST path."""

    hot_window: HotWindowInfo | None
    example_path: str


def is_temporal(sql_type: str) -> bool:
    """Return True when a column of this SQL type is a date or a timestamp."""
    return sql_type == DATE_TYPE or sql_type in TIMESTAMP_TYPES


def sample_value(sql_type: str) -> str | None:
    """Return a sample filter value for an SQL type, None if the type is unknown."""
    if sql_type in INTEGER_TYPES:
        return SAMPLE_INTEGER
    if sql_type in DECIMAL_TYPES:
        return SAMPLE_DECIMAL
    if sql_type == BOOLEAN_TYPE:
        return SAMPLE_BOOLEAN
    if sql_type in TEXT_TYPES:
        return SAMPLE_TEXT
    return None


def example_path(
    spec: DatasetSpec, types: Mapping[str, str], at: datetime, zone: tzinfo
) -> str:
    """Return the REST path of an example over the first usable filter."""
    cnpjs = {key.column for key in spec.entity_keys if key.type == "cnpj"}
    params: dict[str, str] = {}
    for column in spec.filters:
        sql_type = types.get(column)
        if sql_type is None:
            continue
        if is_temporal(sql_type):
            params[f"{column}__gte"] = window_start(spec, at, zone).isoformat()
            break
        value = sample_value(sql_type)
        if value is not None:
            params[column] = SAMPLE_CNPJ if column in cnpjs else value
            break
    params["limit"] = str(DEFAULT_LIMIT)
    return f"{DATASET_PATH.format(name=spec.name)}?{urlencode(params)}"


def window_start(spec: DatasetSpec, at: datetime, zone: tzinfo) -> date:
    """Return the start of the hot window, or the date 30 days before ``at``."""
    if spec.hot_window is not None:
        return spec.hot_window.window_start(at, zone)
    return local_date(at, zone) - timedelta(days=RECENT_DAYS)


def describe(
    catalog: Catalog,
    registry: DatasetRegistry,
    types: ColumnTypes,
    name: str,
    moment: Moment,
) -> DatasetDescription:
    """Return the description of the dataset called ``name``, a ToolError if unknown."""
    by_name = {dataset.name: dataset for dataset in catalog.data}
    if name not in by_name:
        valid = ", ".join(registry.names())
        msg = f"Unknown dataset {name!r}. Valid names: {valid}."
        raise ToolError(msg)
    dataset: CatalogDataset = by_name[name]
    spec = registry.get(name)
    hot = spec.hot_window
    hot_window = (
        HotWindowInfo(column=hot.column, months=hot.months, null_is_hot=hot.null_is_hot)
        if hot is not None
        else None
    )
    return DatasetDescription(
        **dataset.model_dump(),
        hot_window=hot_window,
        example_path=example_path(spec, types.get(name, {}), moment.at, moment.zone),
    )


def describe_dataset_tool(
    read: CatalogReader,
    read_types: ColumnTypesReader,
    registry: DatasetRegistry,
    now: Callable[[], datetime],
    zone: tzinfo,
) -> Callable[[str], Awaitable[DatasetDescription]]:
    """Return the ``describe_dataset`` tool over the catalog and registry."""

    async def describe_dataset(name: str) -> DatasetDescription:
        return describe(
            await read(), registry, await read_types(), name, Moment(now(), zone)
        )

    return describe_dataset
