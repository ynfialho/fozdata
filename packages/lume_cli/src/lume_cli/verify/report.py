"""The ``.verify/`` report: ``report.md`` for people, ``report.json`` for tools."""

import json
import re
from collections import Counter
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

from lume_cli.verify.context import FAILED, PASSED, SKIPPED, Outcome, Status

REPORT_MD = "report.md"
REPORT_JSON = "report.json"
SCREENS = "screens"
MIN_FENCE = 3
LABELS: dict[Status, str] = {PASSED: "PASS", FAILED: "FAIL", SKIPPED: "SKIP"}


@dataclass(frozen=True)
class ItemReport:
    """One item's result, as written to the report."""

    id: str
    kind: str
    where: str
    status: Status
    seconds: float
    reasons: tuple[str, ...]
    warnings: tuple[str, ...]
    output: str

    @classmethod
    def of(
        cls, item_id: str, kind: str, where: str, outcome: Outcome, seconds: float
    ) -> "ItemReport":
        """Build a report line from an item's outcome."""
        return cls(
            item_id,
            kind,
            where,
            outcome.status,
            round(seconds, 3),
            outcome.reasons,
            outcome.warnings,
            outcome.output,
        )

    @property
    def label(self) -> str:
        """Return PASS, FAIL or SKIP."""
        return LABELS[self.status]

    @property
    def detail(self) -> str:
        """Return the first reason or warning, for one-line summaries."""
        notes = self.reasons or self.warnings
        return notes[0] if notes else ""


def counts(reports: Sequence[ItemReport]) -> dict[str, int]:
    """Return how many items passed, failed and were skipped."""
    found = Counter(report.status for report in reports)
    return {status: found[status] for status in (PASSED, FAILED, SKIPPED)}


def summary_line(reports: Sequence[ItemReport]) -> str:
    """Return ``N passed, N failed, N skipped``."""
    total = counts(reports)
    return f"{total[PASSED]} passed, {total[FAILED]} failed, {total[SKIPPED]} skipped"


def summary_table(reports: Sequence[ItemReport]) -> str:
    """Return a fixed-width ``RESULT  ID  KIND  SECONDS  DETAIL`` table."""
    width = max((len(report.id) for report in reports), default=2)
    kind_width = max((len(report.kind) for report in reports), default=4)
    lines = [
        f"{report.label:<6} {report.id:<{width}}  {report.kind:<{kind_width}}  "
        f"{report.seconds:7.2f}s  {report.detail}".rstrip()
        for report in reports
    ]
    return "\n".join(lines)


def fence(text: str) -> str:
    """Return a code fence longer than any run of backticks in text."""
    longest = max((len(run) for run in re.findall(r"`+", text)), default=0)
    return "`" * max(MIN_FENCE, longest + 1)


def _escape(text: str) -> str:
    return text.replace("|", "\\|").replace("\n", " ")


def markdown(reports: Sequence[ItemReport], generated_at: datetime) -> str:
    """Return the Markdown report: a summary table, then each failure and skip."""
    lines = [
        "# lume verify report",
        "",
        f"Generated at {generated_at.isoformat()}: {summary_line(reports)}.",
        "",
        "| Result | ID | Kind | Seconds | Detail |",
        "| --- | --- | --- | --- | --- |",
    ]
    lines += [
        f"| {report.label} | `{report.id}` | {report.kind} | "
        f"{report.seconds:.2f} | {_escape(report.detail)} |"
        for report in reports
    ]
    for report in reports:
        if report.status == PASSED:
            continue
        lines += ["", f"## {report.label} `{report.id}` ({report.where})", ""]
        lines += [f"- {reason}" for reason in report.reasons]
        lines += [f"- warning: {warning}" for warning in report.warnings]
        if report.output:
            lines += [
                "",
                "Command output (last lines):",
                "",
                f"{fence(report.output)}text",
                report.output,
                fence(report.output),
            ]
    return "\n".join(lines) + "\n"


def clear_reports(folder: Path) -> None:
    """Remove the reports and screenshots of an earlier run."""
    for name in (REPORT_MD, REPORT_JSON):
        (folder / name).unlink(missing_ok=True)
    for screenshot in (folder / SCREENS).glob("*.png"):
        screenshot.unlink()


def write_reports(
    folder: Path, reports: Sequence[ItemReport], generated_at: datetime
) -> None:
    """Write ``report.md`` and ``report.json`` and create ``screens/``."""
    (folder / SCREENS).mkdir(parents=True, exist_ok=True)
    (folder / REPORT_MD).write_text(markdown(reports, generated_at), encoding="utf-8")
    document = {
        "generated_at": generated_at.isoformat(),
        "summary": counts(reports),
        "items": [asdict(report) for report in reports],
    }
    (folder / REPORT_JSON).write_text(
        json.dumps(document, indent=2) + "\n", encoding="utf-8"
    )
