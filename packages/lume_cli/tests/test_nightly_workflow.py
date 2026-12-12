"""The nightly workflow: it lists sources at runtime and opens issues."""

import os
import shutil
import stat
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[3]
WORKFLOW = REPO / ".github" / "workflows" / "nightly.yml"
STEP = "Verify every registered source against the real API"
FAKE_UV = """#!/usr/bin/env bash
if [[ "$1" == "run" && "$2" == "python" ]]; then
  printf '%s\\n' "$FAKE_PLAN"
  exit 0
fi
shift 2
folder=""
ids=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --report-dir) folder=$2; shift ;;
    --id) ids="$ids $2"; shift ;;
  esac
  shift
done
echo "uv verify$ids" >> "$FAKE_LOG"
if [[ -n "$FAKE_DRAIN" ]]; then cat > /dev/null; fi
for name in $FAKE_BROKEN; do
  if [[ "$ids" == *"source.$name."* ]]; then
    echo "# FAIL $name" > "$folder/report.md"
    exit 1
  fi
done
echo "# PASS" > "$folder/report.md"
"""
FAKE_GH = """#!/usr/bin/env bash
echo "gh $*" >> "$FAKE_LOG"
case "$1 $2" in
  "label list") printf '%s' "$FAKE_LABELS" ;;
  "issue list") printf '%s' "$FAKE_EXISTING" ;;
esac
"""


def step_script() -> str:
    document = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    steps = document["jobs"]["sources"]["steps"]
    return next(step["run"] for step in steps if step.get("name") == STEP)


def executable(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IEXEC)


def run_workflow(
    tmp_path: Path, plan: str, fake: dict[str, str] | None = None
) -> tuple[int, list[str]]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    executable(bin_dir / "uv", FAKE_UV)
    executable(bin_dir / "gh", FAKE_GH)
    log = tmp_path / "log"
    log.write_text("")
    env = {
        **os.environ,
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "FAKE_PLAN": plan,
        "FAKE_BROKEN": "",
        "FAKE_EXISTING": "",
        "FAKE_LABELS": "source-broken",
        "FAKE_DRAIN": "",
        "FAKE_LOG": str(log),
        "FORCE_FAIL_SOURCE": "",
        **(fake or {}),
    }
    work = tmp_path / "work"
    work.mkdir()
    result = subprocess.run(
        [shutil.which("bash") or "bash", "-c", step_script()],
        cwd=work,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )
    return result.returncode, log.read_text().splitlines()


PLAN = "alpha\tok\tsource.alpha.rows\nbeta\tok\tsource.beta.a\tsource.beta.b"


def test_sources_come_from_the_registry_not_the_workflow() -> None:
    text = WORKFLOW.read_text(encoding="utf-8")
    for name in ("pncp", "receita_cnpj", "cgu_sanctions"):
        assert name not in text


def test_healthy_sources_open_no_issue(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, PLAN)
    assert code == 0
    assert [line for line in log if line.startswith("uv")] == [
        "uv verify source.alpha.rows",
        "uv verify source.beta.a source.beta.b",
    ]
    assert not any(line.startswith("gh issue c") for line in log)


def test_a_broken_source_opens_one_labelled_issue(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, PLAN, {"FAKE_BROKEN": "beta"})
    assert code == 1
    creates = [line for line in log if line.startswith("gh issue create")]
    assert len(creates) == 1
    assert "--title Source broken: beta" in creates[0]
    assert "--label source-broken" in creates[0]
    assert not any("alpha" in line for line in log if line.startswith("gh issue c"))
    body = (tmp_path / "work" / ".verify" / "beta" / "issue.md").read_text()
    assert "# FAIL beta" in body


def test_an_open_issue_gets_a_comment_instead_of_a_duplicate(tmp_path: Path) -> None:
    code, log = run_workflow(
        tmp_path, PLAN, {"FAKE_BROKEN": "alpha", "FAKE_EXISTING": "42"}
    )
    assert code == 1
    assert not any(line.startswith("gh issue create") for line in log)
    assert any(line.startswith("gh issue comment 42 --body-file") for line in log)


def test_a_missing_label_is_created_first(tmp_path: Path) -> None:
    _, log = run_workflow(tmp_path, PLAN, {"FAKE_BROKEN": "alpha", "FAKE_LABELS": ""})
    gh = [line for line in log if line.startswith("gh")]
    create_label = next(i for i, c in enumerate(gh) if c.startswith("gh label create"))
    create_issue = next(i for i, c in enumerate(gh) if c.startswith("gh issue create"))
    assert create_label < create_issue


def test_force_fail_source_opens_the_issue_without_verifying_it(
    tmp_path: Path,
) -> None:
    code, log = run_workflow(tmp_path, PLAN, {"FORCE_FAIL_SOURCE": "alpha"})
    assert code == 1
    assert "uv verify source.alpha.rows" not in log
    assert any(line.startswith("gh issue create") for line in log)


def test_a_source_that_fails_to_load_opens_an_issue(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, "gamma\tbroken\tImportError: nope")
    assert code == 1
    assert any("Source broken: gamma" in line for line in log)


def test_a_source_without_a_feature_item_fails(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, "gamma\tok")
    assert code == 1
    assert any("Source broken: gamma" in line for line in log)


def test_an_empty_plan_fails_instead_of_passing(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, "")
    assert code == 1
    assert log == []


def test_a_command_draining_stdin_does_not_hide_later_sources(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, PLAN, {"FAKE_DRAIN": "1"})
    assert code == 0
    assert "uv verify source.beta.a source.beta.b" in log


def test_force_fail_source_matching_nothing_fails_the_job(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, PLAN, {"FORCE_FAIL_SOURCE": "nope"})
    assert code == 1
    assert not any(line.startswith("gh issue create") for line in log)


def test_a_passing_source_closes_its_open_issue(tmp_path: Path) -> None:
    code, log = run_workflow(tmp_path, PLAN, {"FAKE_EXISTING": "7"})
    assert code == 0
    closes = [line for line in log if line.startswith("gh issue close 7")]
    assert len(closes) == len(PLAN.splitlines())
    assert "--comment" in closes[0]


def test_the_plan_keeps_a_multi_line_load_error_on_one_row() -> None:
    document = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    script = next(
        step["run"]
        for step in document["jobs"]["sources"]["steps"]
        if step.get("name") == STEP
    )
    snippet = script.split("<<'PY'\n", 1)[1].split("\nPY\n", 1)[0]
    patch = (
        "import lume_ingest.registry as r\n"
        "r.load_registry = lambda: r.Registry(\n"
        "    sources={}, broken={'bad': '2 validation errors\\n  a\\tb\\n  c'}\n"
        ")\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", patch + textwrap.dedent(snippet)],
        cwd=REPO,
        check=True,
        capture_output=True,
        text=True,
    )
    assert result.stdout.splitlines() == ["bad\tbroken\t2 validation errors a b c"]


def test_the_plan_reads_the_same_maps_as_verify() -> None:
    assert "default_features" in WORKFLOW.read_text(encoding="utf-8")


@pytest.mark.parametrize("key", ["schedule", "workflow_dispatch"])
def test_workflow_runs_nightly_and_by_hand(key: str) -> None:
    document = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    assert key in document[True]
