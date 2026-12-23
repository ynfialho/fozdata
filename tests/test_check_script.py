"""scripts/check.sh against a fake ``uv`` whose steps succeed or fail on demand."""

import os
import stat
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "check.sh"
COVERAGE_FAILURE = 1
PYTEST_CALL = "uv run pytest --cov --cov-fail-under=80"
FAKE_TOOLS = ("uv", "uvx", "pnpm", "gitleaks")
FAKE_UV = """#!/usr/bin/env bash
echo "$(basename "$0") $*" >> "$FAKE_LOG"
if [[ "$(basename "$0")" == "uv" && "$1" == "run" && "$2" == "pytest" ]]; then
  echo "FAIL Required test coverage of 80% not reached. Total coverage: 79.78%"
  exit "$FAKE_PYTEST_EXIT"
fi
exit 0
"""


class Fake:
    def __init__(self, tmp_path: Path) -> None:
        self.bin = tmp_path / "bin"
        self.bin.mkdir()
        for name in FAKE_TOOLS:
            fake = self.bin / name
            fake.write_text(FAKE_UV, encoding="utf-8")
            fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
        self.log_path = tmp_path / "log"
        self.log_path.write_text("")

    def run(self, *args: str, pytest_exit: int = 0) -> subprocess.CompletedProcess[str]:
        environ = {
            key: value
            for key, value in os.environ.items()
            if key not in {"CI", "PATH"} and not key.startswith("FOZ_")
        }
        return subprocess.run(
            ["/bin/bash", str(SCRIPT), *args],
            env={
                **environ,
                "PATH": f"{self.bin}:/usr/bin:/bin",
                "FAKE_LOG": str(self.log_path),
                "FAKE_PYTEST_EXIT": str(pytest_exit),
            },
            capture_output=True,
            text=True,
            check=False,
        )

    @property
    def calls(self) -> list[str]:
        return self.log_path.read_text().splitlines()


@pytest.fixture
def fake(tmp_path: Path) -> Fake:
    return Fake(tmp_path)


def test_coverage_failure_fails_the_script(fake: Fake) -> None:
    result = fake.run(pytest_exit=COVERAGE_FAILURE)
    assert result.returncode != 0
    assert "FAIL Required test coverage" in result.stdout
    assert "All checks passed." not in result.stdout


def test_coverage_failure_stops_at_the_pytest_step(fake: Fake) -> None:
    fake.run(pytest_exit=COVERAGE_FAILURE)
    assert fake.calls[-1] == PYTEST_CALL
    assert not any("pip-audit" in call for call in fake.calls)
    assert not any(call.startswith("gitleaks") for call in fake.calls)


def test_pytest_runs_with_the_coverage_floor(fake: Fake) -> None:
    fake.run()
    assert PYTEST_CALL in fake.calls


def test_passing_steps_pass_the_script(fake: Fake) -> None:
    result = fake.run()
    assert result.returncode == 0
    assert "All checks passed." in result.stdout
    assert fake.calls[-1].startswith("gitleaks")


def test_fast_mode_skips_pytest(fake: Fake) -> None:
    result = fake.run("--fast", pytest_exit=COVERAGE_FAILURE)
    assert result.returncode == 0
    assert not any("pytest" in call for call in fake.calls)


@pytest.mark.parametrize("args", [(), ("--fast",)])
def test_gitleaks_ignores_inline_allow_comments(
    fake: Fake, args: tuple[str, ...]
) -> None:
    assert fake.run(*args).returncode == 0
    calls = [call for call in fake.calls if call.startswith("gitleaks")]
    assert len(calls) == 1
    assert "--ignore-gitleaks-allow" in calls[0].split()
