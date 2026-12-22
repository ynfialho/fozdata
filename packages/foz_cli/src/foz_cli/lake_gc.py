"""The ``foz lake`` command group and its ``gc`` command.

``foz lake gc`` deletes silver and gold run folders no recent release names.
It is a dry run unless ``--apply`` is given.
"""

from collections.abc import Callable
from datetime import UTC, datetime

import click
from foz_common.settings import Settings
from foz_lake.retention import (
    GcPlan,
    GcRefusedError,
    RunLake,
    plan_gc,
    sweep,
)
from foz_lake.silver import MIN_RUN_AGE_DAYS

DEFAULT_KEEP_RELEASES = 3
DEFAULT_MIN_AGE_DAYS = 7

RunLakeFactory = Callable[[], RunLake]
Clock = Callable[[], datetime]


def run_lake_from_settings() -> RunLake:
    """Return the run-folder lake client configured by FOZ_LAKE_* settings."""
    return RunLake.from_settings(Settings.load())


def utc_clock() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


def describe(plan: GcPlan, min_age_days: int) -> None:
    """Echo what the plan deletes, keeps and leaves alone."""
    click.echo(
        f"newest release {plan.newest}; keeping runs named by "
        f"{len(plan.releases)} releases ({', '.join(plan.releases)}) "
        f"and runs younger than {min_age_days} days"
    )
    for run in plan.doomed:
        click.echo(
            f"delete run {run.run_id}: {len(run.objects)} objects, {run.size} bytes"
        )
    for run_id, reason in sorted(plan.kept.items()):
        click.echo(f"keep run {run_id}: {reason}")
    for folder in plan.ignored:
        click.echo(f"leave {plan.root}{folder}/ alone: not a ULID run folder")
    reasons = sorted(set(plan.kept.values()))
    counts = ", ".join(
        f"{reason} {sum(1 for kept in plan.kept.values() if kept == reason)}"
        for reason in reasons
    )
    click.echo(f"kept: {counts or 'none'}")
    click.echo(
        f"to delete: {len(plan.doomed)} runs, {plan.object_count} objects, "
        f"{plan.size} bytes"
    )


def lake_command(
    factory: RunLakeFactory = run_lake_from_settings, clock: Clock = utc_clock
) -> click.Group:
    """Build the ``foz lake`` group over a run-lake factory and a clock."""

    @click.group(name="lake")
    def lake() -> None:
        """Maintain the lake bucket."""

    @lake.command(name="gc")
    @click.option(
        "--keep-releases",
        type=click.IntRange(min=1),
        default=DEFAULT_KEEP_RELEASES,
        show_default=True,
        help="Keep every run any of the newest N valid releases names.",
    )
    @click.option(
        "--min-age-days",
        type=int,
        default=DEFAULT_MIN_AGE_DAYS,
        show_default=True,
        help=f"Keep every run younger than N days, published or not; at least "
        f"{MIN_RUN_AGE_DAYS}.",
    )
    @click.option(
        "--apply", is_flag=True, help="Delete the runs; without it, only report."
    )
    @click.option("--root", default="", hidden=True)
    def gc(keep_releases: int, min_age_days: int, apply: bool, root: str) -> None:
        """Delete silver and gold run folders no recent release names."""
        store = factory()
        try:
            plan = plan_gc(store, clock(), keep_releases, min_age_days, root)
        except GcRefusedError as error:
            msg = f"refusing to collect: {error}"
            raise click.ClickException(msg) from error
        describe(plan, min_age_days)
        if not apply:
            click.echo("dry run: nothing deleted; pass --apply to delete")
            return
        deleted = sweep(store, plan)
        click.echo(f"deleted {deleted} objects from {len(plan.doomed)} runs")

    return lake
