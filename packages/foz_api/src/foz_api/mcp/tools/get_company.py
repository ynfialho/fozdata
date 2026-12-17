"""``get_company``: a company and its recent procurement summary, as a supplier.

The data is what the portal's supplier profile shows, read through the same
lookup queries as ``/v1/companies/{cnpj}``, ``/v1/companies/{cnpj}/awards``
(filtered to the company as supplier) and ``/v1/companies/{cnpj}/sanctions``:
the company record, the totals and the ten most recent live awards of up to
1,000 awards, and the sanctions registered for the company. The CNPJ may carry
punctuation; a malformed, wrongly checked or unknown CNPJ is a tool error.

Sanctions follow the API: they are returned when the caller's plan reaches the
``sanctions`` dataset's ``min_plan``, whatever the portal shows; otherwise the
field is null.

Rows count against the records quota like REST does: one record for the
company plus every award and sanction row read, whether or not the response
lists it. A spent quota is the REST 402 message as a tool error. When the
quota ends mid-way, the lookups that no longer fit are skipped and ``partial``
is true.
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
    lookup_query,
    plan_rank,
    record_dict,
    require_plan,
)

NAME = "get_company"
TITLE = "Get a company and its procurement summary"
DESCRIPTION = (
    "Get a company by CNPJ (punctuation allowed): its registry record, its "
    "recent procurement summary as a supplier (total value awarded, number of "
    "buyers and the ten most recent awards) and its sanctions. Uses the records "
    "quota like the REST routes: one record for the company plus each award and "
    "sanction row read. An invalid or unknown CNPJ is an error."
)
COMPANY = "company"
AWARDS = "awards"
SANCTIONS = "sanctions"
SUPPLIER_COLUMN = "supplier_cnpj"
AWARDS_LIMIT = 1000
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
    columns: list[str],
    cnpj: str,
    limit: int,
) -> Found:
    """Return up to ``limit`` live rows of a dataset where a column equals ``cnpj``."""
    if limit < 1:
        return Found([], more=True)
    query = lookup_query(spec, columns=columns, value=cnpj, limit=limit)
    found = await access.pool.fetch(query.sql, *query.args)
    rows = [record_dict(spec, row, sync=False) for row in found[:limit]]
    return Found(rows, more=len(found) > limit)


def award_value(award: Row) -> Decimal:
    """Return an award's total value, zero when it has none."""
    value = award["total_value"]
    return Decimal(0) if value is None else Decimal(str(value))


def summarize(awards: list[Row]) -> AwardsSummary:
    """Return the totals and the most recent of the awards that are not cancelled."""
    live = [award for award in awards if award["cancelled_at"] is None]
    dated: list[Row] = [award for award in live if award["awarded_at"] is not None]
    undated = [award for award in live if award["awarded_at"] is None]
    dated.sort(key=lambda award: award["awarded_at"], reverse=True)
    return AwardsSummary(
        total_value=sum((award_value(award) for award in live), Decimal(0)),
        counterparties=len({award["buyer_cnpj"] for award in live}),
        recent=[*dated, *undated][:RECENT_AWARDS],
    )


async def build_profile(
    caller: Caller, registry: DatasetRegistry, cnpj: str
) -> CompanyProfile:
    """Return the profile of ``cnpj``, metering the rows read."""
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
    found = await read_rows(access, company_spec, cnpj_columns(company_spec), cnpj, 1)
    if not found.rows:
        msg = "No company has that CNPJ."
        raise ToolError(msg)
    budget = budget.spend(found.records)
    awards = await read_rows(
        access, awards_spec, [SUPPLIER_COLUMN], cnpj, budget.cap(AWARDS_LIMIT)
    )
    budget = budget.spend(awards.records)
    sanctions: Found | None = None
    if reaches(sanctions_spec, tier):
        sanctions = await read_rows(
            access,
            sanctions_spec,
            cnpj_columns(sanctions_spec),
            cnpj,
            budget.cap(SANCTIONS_LIMIT),
        )
    read = found.records + awards.records + (sanctions.records if sanctions else 0)
    await meter.add(principal.account_id, read)
    return CompanyProfile(
        company=found.rows[0],
        awards=summarize(awards.rows),
        sanctions=sanctions.rows if sanctions is not None else None,
        partial=awards.more or (sanctions is not None and sanctions.more),
    )


def get_company_tool(
    caller: CallerReader, registry: DatasetRegistry
) -> Callable[[str, Context[Any, Any]], Awaitable[CompanyProfile]]:
    """Return the ``get_company`` tool over the caller reader and registry."""

    async def get_company(cnpj: str, ctx: Context[Any, Any]) -> CompanyProfile:
        return await build_profile(caller(ctx), registry, parse_cnpj(cnpj))

    return get_company
