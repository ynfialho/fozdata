"""The ``foz verify`` command.

Exit codes: 0 when every selected item passed or was skipped; 1 when an item
failed or nothing matched the selection; 2 when a feature map is invalid or
an option is wrong.
"""

import logging
import time
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import click

from foz_cli.verify import api_route, bronze_table, gold_table, page, source_dataset
from foz_cli.verify.context import (
    FAILED,
    Context,
    Outcome,
    Shared,
    SharedApi,
    failed,
)
from foz_cli.verify.loader import (
    TEST_MAPS,
    FeatureMapError,
    LocatedItem,
    display,
    expand,
    load_maps,
)
from foz_cli.verify.report import (
    ItemReport,
    clear_reports,
    summary_line,
    summary_table,
    write_reports,
)
from foz_cli.verify.schema import (
    KINDS,
    SOURCE_DATASET,
    ApiRouteItem,
    BronzeTableItem,
    GoldTableItem,
    Item,
    PageItem,
    SourceDatasetItem,
)

FEATURES_DIR = "features"
REPORT_DIR = Path(".verify")
EXIT_FAILED = 1
EXIT_INVALID = 2
logger = logging.getLogger(__name__)


class InvalidFeatureMapError(click.ClickException):
    """A feature map could not be read; exits 2."""

    exit_code = EXIT_INVALID


def run_item(item: Item, context: Context, *, live: bool = False) -> Outcome:
    """Run the executor registered for the item's kind."""
    match item:
        case SourceDatasetItem():
            return source_dataset.check(item, context, live=live)
        case BronzeTableItem():
            return bronze_table.check(item, context)
        case GoldTableItem():
            return gold_table.check(item, context)
        case ApiRouteItem():
            return api_route.check(item, context)
        case PageItem():
            return page.check(item, context)


def guarded(item: Item, context: Context, *, live: bool = False) -> Outcome:
    """Run an item, turning any error into that item's failure."""
    try:
        return run_item(item, context, live=live)
    except Exception as error:
        logger.exception("%s raised", item.id)
        return failed(f"{type(error).__name__}: {error}")


def close_all(*resources: Shared[Any]) -> Exception | None:
    """Close every resource even if one fails; return the first error."""
    first: Exception | None = None
    for resource in resources:
        try:
            resource.close()
        except Exception as error:
            first = first or error
    return first


def default_features(start: Path) -> Path:
    """Return the ``features`` folder of the nearest ancestor of start."""
    for folder in (start, *start.parents):
        candidate = folder / FEATURES_DIR
        if candidate.is_dir():
            return candidate
    msg = f"no {FEATURES_DIR}/ folder above {start}; pass --features"
    raise click.UsageError(msg)


def select(
    items: Sequence[LocatedItem], kind: str | None, ids: Sequence[str]
) -> list[LocatedItem]:
    """Return the items of ``kind`` and ``ids``; unknown ids are a usage error."""
    known = {located.item.id for located in items}
    unknown = [item_id for item_id in ids if item_id not in known]
    if unknown:
        msg = f"no feature items with id {', '.join(unknown)}"
        raise click.UsageError(msg)
    return [
        located
        for located in items
        if (kind is None or located.item.kind == kind)
        and (not ids or located.item.id in ids)
    ]


def nothing_selected(
    kind: str | None,
    ids: Sequence[str],
    searched: Sequence[Path],
    paths: Sequence[Path],
) -> str:
    """Return the message printed when no item matches the selection."""
    where = ", ".join(display(path) for path in searched)
    if not paths:
        skipped = ", ".join(sorted(TEST_MAPS))
        return (
            f"No feature maps in {where} (test-only maps are read only when "
            f"passed with --features: {skipped}). Nothing was verified."
        )
    wanted = [f"kind {kind}"] if kind else []
    wanted += [f"id {', '.join(ids)}"] if ids else []
    scope = " and ".join(wanted)
    read = ", ".join(display(path) for path in paths)
    return f"No feature items of {scope} in {read}. Nothing was verified."


def verify_command(context: Context) -> click.Command:
    """Return ``foz verify``, running items through ``context``."""

    @click.command(name="verify")
    @click.option("--kind", type=click.Choice(KINDS), help="Only items of this kind.")
    @click.option("--id", "ids", multiple=True, help="Only this item; repeatable.")
    @click.option(
        "--features",
        "features",
        multiple=True,
        type=click.Path(exists=True, path_type=Path),
        help=(
            "Feature map file or folder; repeatable. Defaults to the nearest "
            f"{FEATURES_DIR}/ above here, without test-only maps."
        ),
    )
    @click.option(
        "--live",
        is_flag=True,
        help=(
            "Check source_dataset items against the real sources: ingest from "
            "yesterday to today, no cassette, at least one record."
        ),
    )
    @click.option(
        "--report-dir",
        type=click.Path(file_okay=False, path_type=Path),
        default=REPORT_DIR,
        show_default=True,
        help="Where report.md, report.json and screens/ are written.",
    )
    def verify(
        kind: str | None,
        ids: tuple[str, ...],
        features: tuple[Path, ...],
        live: bool,
        report_dir: Path,
    ) -> None:
        """Run feature map items and report PASS, FAIL or SKIP for each."""
        if live and kind not in (None, SOURCE_DATASET):
            msg = f"--live only checks {SOURCE_DATASET} items, not --kind {kind}"
            raise click.UsageError(msg)
        kind = SOURCE_DATASET if live else kind
        clear_reports(report_dir)
        searched = list(features) or [default_features(Path.cwd())]
        paths = expand(searched)
        try:
            items = load_maps(paths)
        except FeatureMapError as error:
            raise InvalidFeatureMapError(str(error)) from error
        selected = select(items, kind, ids)
        if not selected:
            click.echo(nothing_selected(kind, ids, searched, paths), err=True)
            raise SystemExit(EXIT_FAILED)
        reports: list[ItemReport] = []
        generated_at = datetime.now(UTC)
        shared = SharedApi(context.api)
        shared_site = Shared(context.web)
        shared_context = replace(
            context, api=shared, web=shared_site, screens_dir=report_dir / "screens"
        )
        close_error: Exception | None = None
        try:
            for located in selected:
                item = located.item
                started = time.monotonic()
                outcome = guarded(item, shared_context, live=live)
                elapsed = time.monotonic() - started
                reports.append(
                    ItemReport.of(item.id, item.kind, located.where, outcome, elapsed)
                )
        finally:
            close_error = close_all(shared_site, shared)
        write_reports(report_dir, reports, generated_at)
        click.echo(summary_table(reports))
        click.echo(
            f"\n{summary_line(reports)}. Report: {display(report_dir)}/report.md"
        )
        if close_error is not None:
            msg = f"closing the API or site failed: {close_error}"
            raise click.ClickException(msg) from close_error
        if any(report.status == FAILED for report in reports):
            raise SystemExit(EXIT_FAILED)

    return verify
