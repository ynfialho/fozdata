"""``query_dataset``: rows of one dataset, as ``GET /v1/datasets/{name}`` serves them.

The tool runs the core steps of the REST handler in its order: quota, plan,
filters and cursor, the recent or full feed of :mod:`foz_api.core.routing`,
then the page. ``data``, ``next_cursor``, ``has_more`` and ``coverage`` hold
the values REST gives the same request, and a cursor works on both. A page
holds at most :data:`MAX_LIMIT` rows, so an answer stays small for a model.

``/mcp`` is exempt from the records quota at the HTTP layer, so the tool checks
it and meters the rows it returns, after the read: a failed read charges
nothing. A refusal the REST route also makes is a tool error with its message.

Two requests REST cannot receive are refused, since either would answer with
other rows than asked: an argument the tool does not have, and a number or a
boolean as the value of a text column, which loses leading zeros.
"""

import json
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from typing import Any

from foz_datasets.registry import DatasetRegistry, DatasetSpec
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.mcpserver.utilities.func_metadata import ArgModelBase
from pydantic import BaseModel, ConfigDict, Field, model_validator

from foz_api.core.errors import ApiError
from foz_api.core.query import (
    RANGE_OPERATORS,
    decode_cursor,
    encode_json,
    is_text,
    parse_filters,
    require_plan,
)
from foz_api.core.routing import SyncFeeds, SyncRequest, as_utc, sync_document
from foz_api.mcp.tools.get_company import Caller, CallerReader

NAME = "query_dataset"
TITLE = "Read rows of a dataset"
DEFAULT_LIMIT = 20
MAX_LIMIT = 50
DESCRIPTION = (
    "Read rows of one dataset, with filters and a cursor, like "
    "GET /v1/datasets/{name}. `filters` is an object with the REST filter names: "
    "`column`, `column__gte` and `column__lte`; describe_dataset lists the "
    "columns that filter. Codes such as CNPJ are strings: send a CNPJ as all 14 "
    "digits, leading zeros included and without punctuation. Returns `data`, "
    "`next_cursor`, `has_more` and "
    f"`coverage`. A call returns at most {MAX_LIMIT} rows (`limit`, default "
    f"{DEFAULT_LIMIT}). While `has_more` is true, continue by sending "
    "`next_cursor` as `cursor` with the other arguments unchanged. Rows come in "
    "the order they last changed, and deleted rows are included with "
    "`deleted_at` set. `updated_since` returns only rows changed from that time "
    "on. A large dataset answers with its recent rows: when `coverage.partial` "
    "is true, older rows may be missing, and `coverage.window` names the column "
    "and date the recent rows start at. `history=true` reads the full dataset "
    "and needs a plan with history, as does a filter on that column before that "
    "date; start such a read without a cursor. Uses the records quota like the "
    "REST route, one record per row returned, and returns fewer rows when the "
    "quota is running out."
)
FilterValue = str | int | float | bool


class QueryResult(BaseModel):
    """One page of a dataset, with the fields of the REST answer."""

    data: list[dict[str, Any]]
    next_cursor: str | None
    has_more: bool
    coverage: dict[str, Any]


class Arguments(ArgModelBase):
    """What a call asks for, under the REST parameter names.

    The input schema of the tool is made of these fields, and no others.
    """

    model_config = ConfigDict(extra="forbid")

    name: str
    filters: dict[str, FilterValue] | None = Field(
        None,
        description=(
            "REST filter names and their values. Text columns, codes such as "
            "CNPJ included, take strings."
        ),
    )
    limit: int = DEFAULT_LIMIT
    cursor: str | None = None
    updated_since: datetime | None = None
    history: bool = False

    @model_validator(mode="before")
    @classmethod
    def only_known(cls, data: Any) -> Any:
        """Refuse an argument the tool does not have, instead of dropping it."""
        unknown = [name for name in data if name not in cls.model_fields]
        if unknown:
            named = ", ".join(repr(name) for name in unknown)
            msg = f"Unknown argument {named}. Filters go inside `filters`."
            raise ValueError(msg)
        return data


def check_text(
    spec: DatasetSpec,
    filters: dict[str, FilterValue],
    types: Mapping[str, str],
) -> None:
    """Raise a ToolError for a value of a text column that is not a string."""
    for name, value in filters.items():
        column = name
        for suffix in RANGE_OPERATORS:
            column = column.removesuffix(suffix)
        if column not in spec.filters or isinstance(value, str):
            continue
        if is_text(types.get(column, "text")):
            msg = (
                f"Filter {name} is text: send its value as a string. A CNPJ is "
                "all 14 digits, leading zeros included."
            )
            raise ToolError(msg)


def parameter(value: FilterValue) -> str:
    """Return a filter value as the query string of the REST route holds it."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def dataset_of(registry: DatasetRegistry, name: str) -> DatasetSpec:
    """Return the dataset called ``name``, a ToolError naming them all if unknown."""
    if name not in registry.names():
        known = ", ".join(registry.names())
        msg = f"Not Found: no dataset {name!r}. The datasets are: {known}."
        raise ToolError(msg)
    return registry.get(name)


async def read_page(
    caller: Caller, feeds: SyncFeeds, registry: DatasetRegistry, asked: Arguments
) -> QueryResult:
    """Return the page of a call and meter its rows."""
    principal, meter = caller.principal, caller.meter
    await meter.enforce_quota(principal)
    spec = dataset_of(registry, asked.name)
    require_plan(spec, principal.plan.tier)
    position = decode_cursor(asked.cursor) if asked.cursor else None
    filters = asked.filters or {}
    types = await feeds.access.column_types(spec)
    check_text(spec, filters, types)
    conditions = parse_filters(
        spec,
        [(name, parameter(value)) for name, value in filters.items()],
        types,
        frozenset(),
    )
    since = as_utc(asked.updated_since)
    request = SyncRequest(spec, conditions, position, since, asked.history)
    route = feeds.route(request, history=principal.plan.history)
    if not 1 <= asked.limit <= MAX_LIMIT:
        msg = f"limit must be between 1 and {MAX_LIMIT} for this tool."
        raise ToolError(msg)
    size = await meter.within_quota(principal, asked.limit)
    route = await feeds.resolve(route)
    found = await feeds.page(route, size, principal.account_id)
    document = json.loads(encode_json(sync_document(route, found, size)))
    result = QueryResult.model_validate(document)
    await meter.add(principal.account_id, len(found.rows))
    return result


def query_dataset_tool(
    caller: CallerReader,
    feeds: Callable[[], SyncFeeds],
    registry: DatasetRegistry,
) -> Callable[..., Awaitable[QueryResult]]:
    """Return the ``query_dataset`` tool over the caller, feeds and registry.

    It takes the fields of :class:`Arguments` as keywords.
    """

    async def query_dataset(ctx: Context[Any, Any], **arguments: Any) -> QueryResult:
        asked = Arguments(**arguments)
        try:
            return await read_page(caller(ctx), feeds(), registry, asked)
        except ApiError as error:
            raise ToolError(error.problem.detail) from error

    return query_dataset
