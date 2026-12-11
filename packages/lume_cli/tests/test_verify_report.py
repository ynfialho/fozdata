"""Tests for the record audit and the .verify report, without services."""

import json
from datetime import UTC, datetime
from pathlib import Path

from lume_cli.verify.audit import RecordAudit
from lume_cli.verify.context import FAILED, PASSED, Outcome, failed, skipped
from lume_cli.verify.report import (
    ItemReport,
    fence,
    markdown,
    summary_table,
    write_reports,
)
from lume_cli.verify.schema import RecordExpect

SCOPE = "fake.rows 2026-11-03..2026-11-03"
WHEN = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)


def audit(expect: RecordExpect, records: list[dict[str, object]]) -> list[str]:
    checker = RecordAudit(expect)
    checker.add_all(records)
    return checker.reasons(SCOPE)


def test_audit_passes_records_that_meet_the_expectation() -> None:
    expect = RecordExpect(min_records=2, unique=("id", ("a", "b")), not_null=("id",))
    records: list[dict[str, object]] = [
        {"id": 1, "a": 1, "b": 1},
        {"id": 2, "a": 1, "b": 2},
    ]
    assert audit(expect, records) == []


def test_audit_explains_each_miss_with_numbers() -> None:
    expect = RecordExpect(min_records=5, unique=("id", ("a", "b")), not_null=("c",))
    records: list[dict[str, object]] = [
        {"id": 1, "a": 1, "b": 1, "c": "x"},
        {"id": 1, "a": 1, "b": 1, "c": None},
        {"id": 1, "a": {"z": 1, "y": 2}, "b": 1},
    ]
    assert audit(expect, records) == [
        f"min_records: expected at least 5, got 3 ({SCOPE})",
        f"unique id: 2 repeated record(s), e.g. [1] ({SCOPE})",
        f"unique (a, b): 1 repeated record(s), e.g. [1, 1] ({SCOPE})",
        f"not_null c: 2 record(s) missing or null, first is record 2 ({SCOPE})",
    ]


def test_missing_fields_count_as_null_in_unique_keys() -> None:
    expect = RecordExpect(unique=("id",))
    assert audit(expect, [{}, {"id": None}]) == [
        f"unique id: 1 repeated record(s), e.g. [null] ({SCOPE})"
    ]


def report(item_id: str, outcome: Outcome) -> ItemReport:
    return ItemReport.of(item_id, "source_dataset", "features/x.yaml:3", outcome, 0.5)


def test_reports_name_the_failing_item_and_why(tmp_path: Path) -> None:
    reports = [
        report("source.ok", Outcome(PASSED)),
        report("source.bad", failed("min_records: | 1", output="last line")),
        report("web.later", skipped("page checks arrive with T16")),
    ]
    write_reports(tmp_path, reports, WHEN)
    markdown = (tmp_path / "report.md").read_text()
    assert "1 passed, 1 failed, 1 skipped." in markdown
    assert "| FAIL | `source.bad` | source_dataset | 0.50 | min_records: \\| 1 |" in (
        markdown
    )
    assert "## FAIL `source.bad` (features/x.yaml:3)\n\n- min_records: | 1" in markdown
    assert "```text\nlast line\n```" in markdown
    assert "- warning: page checks arrive with T16" in markdown
    assert "## PASS" not in markdown
    document = json.loads((tmp_path / "report.json").read_text())
    assert document["summary"] == {"pass": 1, "fail": 1, "skip": 1}
    assert document["items"][1]["status"] == FAILED
    assert document["items"][1]["reasons"] == ["min_records: | 1"]
    assert (tmp_path / "screens").is_dir()


def test_summary_table_aligns_columns() -> None:
    table = summary_table(
        [report("a", Outcome(PASSED)), report("longer.id", failed("why"))]
    ).splitlines()
    assert table[0] == "PASS   a          source_dataset     0.50s"
    assert table[1] == "FAIL   longer.id  source_dataset     0.50s  why"


def test_fence_is_longer_than_any_backtick_run() -> None:
    assert fence("plain") == "```"
    assert fence("a ```` b ` c") == "`````"
    output = "```\ninjected\n```"
    text = markdown([report("x", failed("why", output=output))], WHEN)
    assert f"````text\n{output}\n````" in text
