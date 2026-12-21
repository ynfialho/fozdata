"""The pr-files workflow stays safe and separate from the heavy CI jobs."""

from pathlib import Path
from typing import Any

import yaml

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github" / "workflows"


def load(name: str) -> dict[Any, Any]:
    return yaml.safe_load((WORKFLOWS / name).read_text())


def test_triggers_on_pull_request_edits_with_read_only_permissions() -> None:
    workflow = load("pr-files.yml")
    trigger = workflow[True]
    assert set(trigger) == {"pull_request"}
    assert set(trigger["pull_request"]["types"]) == {
        "opened",
        "synchronize",
        "reopened",
        "edited",
    }
    assert workflow["permissions"] == {"contents": "read"}


def test_has_its_own_concurrency_group_apart_from_ci() -> None:
    pr_files = load("pr-files.yml")["concurrency"]["group"]
    ci = load("ci.yml")["concurrency"]["group"]
    assert pr_files != ci
    assert pr_files.startswith("pr-files-")


def test_the_pr_body_never_reaches_a_run_script_by_interpolation() -> None:
    workflow = load("pr-files.yml")
    for job in workflow["jobs"].values():
        for step in job["steps"]:
            assert "${{" not in step.get("run", "")
    text = (WORKFLOWS / "pr-files.yml").read_text()
    assert "PR_BODY: ${{ github.event.pull_request.body }}" in text
    assert "pull_request_target" not in text


def test_the_heavy_ci_workflow_does_not_rerun_on_body_edits() -> None:
    trigger = load("ci.yml")[True]
    assert "types" not in (trigger["pull_request"] or {})
