"""scripts/replay.sh against a throwaway git repository and a fake ``uv``."""

import os
import shutil
import signal
import subprocess
import time
from collections.abc import Sequence
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "replay.sh"
USAGE = 2
CASES = ("case-a", "case-b", "case-c", "case-d")
LABEL = "run-1"
REFERENCE = "tests/test_reference.py"
FIXTURE = "data/reference.csv"
HEADER = "| Case | Model |"
GIT = shutil.which("git") or "git"
FAKE_UV = """#!/bin/sh
touch "$UV_MARKER"
exec sleep 30
"""


def git(repo: Path, *args: str) -> str:
    completed = subprocess.run(
        [GIT, "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=True,
    )
    return completed.stdout.strip()


def commit(repo: Path, files: dict[str, str], message: str) -> str:
    for name, text in files.items():
        path = repo / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    git(repo, "add", "--all")
    git(repo, "commit", "-q", "-m", message)
    return git(repo, "rev-parse", "HEAD")


class Sandbox:
    def __init__(self, root: Path) -> None:
        self.repo = root / "repo"
        self.repo.mkdir()
        self.bin = root / "bin"
        self.bin.mkdir()
        self.marker = root / "uv-started"
        git(self.repo, "init", "-q", "-b", "main")
        git(self.repo, "config", "user.email", "replay@example.invalid")
        git(self.repo, "config", "user.name", "Replay Test")
        script = self.repo / "scripts" / "replay.sh"
        script.parent.mkdir()
        shutil.copy(SCRIPT, script)
        self.parent = commit(self.repo, {"app.txt": "v1\n"}, "parent")
        self.merge = commit(
            self.repo,
            {
                "app.txt": "v2\n",
                REFERENCE: "def test_ok():\n    pass\n",
                FIXTURE: "a,b\n",
            },
            "merge",
        )
        git(self.repo, "checkout", "-q", self.parent)
        git(self.repo, "checkout", "-q", "-b", "cases")

    def add_case(self, case: str, reference: str) -> None:
        env = "\n".join(
            [
                f"CASE_ID={case}",
                f"ISSUE={case.upper()}",
                'TITLE="Test case"',
                "MODEL=haiku",
                f"PARENT={self.parent}",
                f"MERGE={self.merge}",
                f'REFERENCE_TESTS="{reference}"',
                'ACCEPTANCE="true"',
                'NEEDS=""',
            ]
        )
        case_dir = self.repo / "evals" / "replay" / "cases" / case
        case_dir.mkdir(parents=True, exist_ok=True)
        (case_dir / "case.env").write_text(env + "\n")

    def environment(self) -> dict[str, str]:
        return {
            **os.environ,
            "PATH": f"{self.bin}{os.pathsep}{os.environ['PATH']}",
            "UV_MARKER": str(self.marker),
        }

    def command(self, *args: str) -> list[str]:
        script = str(self.repo / "scripts" / "replay.sh")
        return [shutil.which("bash") or "bash", script, *args]

    def run(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            self.command(*args),
            env=self.environment(),
            capture_output=True,
            text=True,
            check=False,
        )

    def worktree(self, case: str) -> Path:
        return self.repo / ".claude" / "worktrees" / f"replay-{case}-{LABEL}"

    def developer_commit(self, case: str) -> Path:
        worktree = self.worktree(case)
        commit(worktree, {"app.txt": "developer\n"}, "developer")
        return worktree

    def results(self) -> str:
        return (self.repo / "evals" / "replay" / "results" / f"{LABEL}.md").read_text()


@pytest.fixture
def sandbox(tmp_path: Path) -> Sandbox:
    return Sandbox(tmp_path)


def start_all(sandbox: Sandbox, cases: Sequence[str]) -> list[subprocess.Popen[str]]:
    return [
        subprocess.Popen(
            sandbox.command("grade", case, LABEL),
            env=sandbox.environment(),
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        for case in cases
    ]


@pytest.mark.parametrize("case", ["../cases", "a/b", "Upper", "-x", ""])
def test_an_unsafe_case_id_is_refused_before_anything_is_sourced(
    sandbox: Sandbox, case: str
) -> None:
    result = sandbox.run("prepare", case, LABEL)

    assert result.returncode == USAGE
    assert "case must match" in result.stderr


def test_parallel_grades_write_one_header_and_every_row(sandbox: Sandbox) -> None:
    for case in CASES:
        sandbox.add_case(case, FIXTURE)
        assert sandbox.run("prepare", case, LABEL).returncode == 0
        sandbox.developer_commit(case)

    processes = start_all(sandbox, CASES)
    codes = [process.wait(timeout=60) for process in processes]

    assert codes == [0] * len(CASES)
    lines = sandbox.results().splitlines()
    assert sum(line.startswith(HEADER) for line in lines) == 1
    rows = [line for line in lines if line.startswith("| case-")]
    assert sorted(row.split(" | ")[0] for row in rows) == [f"| {c}" for c in CASES]
    for case in CASES:
        assert not (sandbox.worktree(case) / FIXTURE).exists()


def test_an_interrupted_grade_removes_the_reference_tests(sandbox: Sandbox) -> None:
    fake_uv = sandbox.bin / "uv"
    fake_uv.write_text(FAKE_UV)
    fake_uv.chmod(0o755)
    sandbox.add_case(CASES[0], REFERENCE)
    assert sandbox.run("prepare", CASES[0], LABEL).returncode == 0
    worktree = sandbox.developer_commit(CASES[0])

    process = subprocess.Popen(
        sandbox.command("grade", CASES[0], LABEL),
        env=sandbox.environment(),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    deadline = time.monotonic() + 30
    while not sandbox.marker.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert (worktree / REFERENCE).exists()
    os.killpg(process.pid, signal.SIGTERM)

    assert process.wait(timeout=30) != 0
    assert not (worktree / REFERENCE).exists()
    assert git(worktree, "status", "--porcelain") == ""
