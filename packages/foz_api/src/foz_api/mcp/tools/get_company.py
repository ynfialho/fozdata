"""``get_company``: a company and its recent procurement summary, as a supplier.

The data is what the portal's supplier profile shows, read through the core
query layer with the same lookups as ``/v1/companies/{cnpj}``,
``/v1/companies/{cnpj}/awards`` (the company as supplier) and
``/v1/companies/{cnpj}/sanctions``: the company record, the sum of the value
and the number of distinct buyers of all its live awards (not cancelled),
computed in SQL, its ten most recent live awards, and its sanctions. The CNPJ
may carry punctuation; a malformed, wrongly checked or unknown CNPJ is a tool
error.

Sanctions follow the API: they are returned when the caller's plan reaches the
``sanctions`` dataset's ``min_plan``, whatever the portal shows; otherwise the
field is null.

The records quota counts the rows returned, like REST: one for the company, one
per recent award and one per sanction; the aggregates are free. The rows are
metered last, once the profile is built, so a failing lookup charges nothing.
A spent quota is the REST 402 message as a tool error. When the quota ends
mid-way, fewer rows are returned and ``partial`` is true. The tool is registered
only when the registry has the ``company``, ``awards`` and ``sanctions``
datasets.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

from foz_common.types import Cnpj
from foz_datasets.registry import DatasetRegistry, DatasetSpec
from mcp.server.mcpserver import Context
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel

from foz_api.core.auth import Principal
from foz_api.core.errors import ApiError
from foz_api.core.metering import Meter
from foz_api.core.query import (
    DatasetAccess,
    Match,
    Ordering,
    aggregate_query,
    lookup_query,
    plan_rank,
    record_dict,
    require_plan,
)
from foz_api.mcp.tools.arguments import ToolArguments

NAME = "get_company"
TITLE = "Get a company and its procurement summary"
DESCRIPTION = (
    "Get a company by CNPJ (punctuation allowed): its registry record, its "
    "procurement summary as a supplier (total value and number of buyers over "
    "all its live awards, and its ten most recent awards) and its sanctions. "
    "Uses the records quota like the REST routes: one record for the company, "
    "one per recent award and one per sanction. An invalid or unknown CNPJ is "
    "an error."
)
COMPANY = "company"
AWARDS = "awards"
SANCTIONS = "sanctions"
SUPPLIER_COLUMN = "supplier_cnpj"
BUYER_COLUMN = "buyer_cnpj"
VALUE_COLUMN = "total_value"
CANCELLED_COLUMN = "cancelled_at"
RECENT_ORDER = (Ordering("awarded_at", descending=True, nulls_last=True),)
REQUIRES = (COMPANY, AWARDS, SANCTIONS)
SANCTIONS_LIMIT = 100
RECENT_AWARDS = 10
Row = dict[str, Any]


@dataclass(frozen=True)
class Caller:
    """The account behind a tool call and what it reads and meters with."""

    principal: Principal
    meter: Meter
    access: DatasetAccess


CallerReader = Callable[[Context[Any, Any]], Caller]


class Arguments(ToolArguments):
    """The company to read."""

    cnpj: str


class AwardsSummary(BaseModel):
    """The live awards read for a company as supplier."""

    total_value: Decimal
    counterparties: int
    recent: list[Row]


class CompanyProfile(BaseModel):
    """A company, its awards summary and its sanctions."""

    company: Row
    awards: AwardsSummary
    sanctions: list[Row] | None
    partial: bool


@dataclass(frozen=True)
class Budget:
    """Records the caller may still read this month; None is unlimited."""

    left: int | None

    def cap(self, size: int) -> int:
        """Return ``size``, or what is left if that is less."""
        return size if self.left is None else min(size, self.left)

    def spend(self, records: int) -> "Budget":
        """Return the budget after reading ``records`` rows."""
        return Budget(None if self.left is None else max(0, self.left - records))


@dataclass(frozen=True)
class Found:
    """Rows read from one dataset, and whether more matched."""

    rows: list[Row]
    more: bool

    @property
    def records(self) -> int:
        """Return how many rows were read."""
        return len(self.rows)


def parse_cnpj(value: str) -> str:
    """Return the validated CNPJ without punctuation, a ToolError if invalid."""
    try:
        return str(Cnpj.from_masked(value))
    except ValueError as error:
        msg = f"Invalid CNPJ: {error}."
        raise ToolError(msg) from error


def cnpj_columns(spec: DatasetSpec) -> list[str]:
    """Return the columns of a dataset that hold a CNPJ."""
    return [key.column for key in spec.entity_keys if key.type == "cnpj"]


def reaches(spec: DatasetSpec, tier: str) -> bool:
    """Return whether ``tier`` is at least the dataset's ``min_plan``."""
    return plan_rank(tier) >= plan_rank(spec.min_plan)


def require(spec: DatasetSpec, tier: str) -> None:
    """Raise a ToolError with the REST message unless ``tier`` reaches ``spec``."""
    try:
        require_plan(spec, tier)
    except ApiError as error:
        raise ToolError(error.problem.detail) from error


async def read_rows(
    access: DatasetAccess,
    spec: DatasetSpec,
    match: Match,
    limit: int,
    ordering: tuple[Ordering, ...] = (),
) -> Found:
    """Return up to ``limit`` live rows of a dataset that ``match`` selects."""
    query = lookup_query(spec, match, limit=limit, ordering=ordering)
    found = await access.pool.fetch(query.sql, *query.args)
    rows = [record_dict(spec, row, sync=False) for row in found[:limit]]
    return Found(rows, more=len(found) > limit)


async def summarize(
    access: DatasetAccess, spec: DatasetSpec, cnpj: str, recent: list[Row]
) -> AwardsSummary:
    """Return the totals of the live awards of ``cnpj`` with the ``recent`` ones."""
    query = aggregate_query(
        spec,
        Match([SUPPLIER_COLUMN], cnpj, [CANCELLED_COLUMN]),
        total=VALUE_COLUMN,
        distinct=BUYER_COLUMN,
    )
    totals = (await access.pool.fetch(query.sql, *query.args))[0]
    return AwardsSummary(
        total_value=Decimal(str(totals["total"])),
        counterparties=int(totals["distinct_count"]),
        recent=recent,
    )


async def build_profile(
    caller: Caller, registry: DatasetRegistry, cnpj: str
) -> CompanyProfile:
    """Return the profile of ``cnpj``, metering the rows returned."""
    principal, meter, access = caller.principal, caller.meter, caller.access
    tier = principal.plan.tier
    company_spec = registry.get(COMPANY)
    awards_spec = registry.get(AWARDS)
    sanctions_spec = registry.get(SANCTIONS)
    require(company_spec, tier)
    require(awards_spec, tier)
    try:
        await meter.enforce_quota(principal)
    except ApiError as error:
        raise ToolError(error.problem.detail) from error
    budget = Budget((await meter.usage(principal)).remaining)
    company = await read_rows(
        access, company_spec, Match(cnpj_columns(company_spec), cnpj), 1
    )
    if not company.rows:
        msg = "No company has that CNPJ."
        raise ToolError(msg)
    budget = budget.spend(company.records)
    recent_size = budget.cap(RECENT_AWARDS)
    recent = await read_rows(
        access,
        awards_spec,
        Match([SUPPLIER_COLUMN], cnpj, [CANCELLED_COLUMN]),
        recent_size,
        RECENT_ORDER,
    )
    budget = budget.spend(recent.records)
    cut = recent.more and recent_size < RECENT_AWARDS
    sanctions: Found | None = None
    if reaches(sanctions_spec, tier):
        size = budget.cap(SANCTIONS_LIMIT)
        sanctions = await read_rows(
            access, sanctions_spec, Match(cnpj_columns(sanctions_spec), cnpj), size
        )
        cut = cut or (sanctions.more and size < SANCTIONS_LIMIT)
    returned = company.records + recent.records
    returned += sanctions.records if sanctions is not None else 0
    profile = CompanyProfile(
        company=company.rows[0],
        awards=await summarize(access, awards_spec, cnpj, recent.rows),
        sanctions=sanctions.rows if sanctions is not None else None,
        partial=cut,
    )
    await meter.add(principal.account_id, returned)
    return profile


def get_company_tool(
    caller: CallerReader, registry: DatasetRegistry
) -> Callable[[str, Context[Any, Any]], Awaitable[CompanyProfile]]:
    """Return the ``get_company`` tool over the caller reader and registry."""

    async def get_company(cnpj: str, ctx: Context[Any, Any]) -> CompanyProfile:
        return await build_profile(caller(ctx), registry, parse_cnpj(cnpj))

    return get_company
