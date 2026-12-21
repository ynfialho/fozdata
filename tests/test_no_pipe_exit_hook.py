import json
import subprocess
import sys
from pathlib import Path

import pytest

HOOK = Path(__file__).resolve().parents[1] / ".claude" / "hooks" / "no-pipe-exit.py"
EXIT_BLOCKED = 2
MESSAGE = (
    "A pipe hides the exit code; run `scripts/check.sh > log 2>&1; echo exit=$?`"
    " then read the log"
)
BLOCKED_COMMANDS = [
    "uv run pytest -q packages/x | tail -3",
    "scripts/check.sh 2>&1 | tail -20",
    "cd /repo && uv run pytest -q a b c 2>&1 | grep passed",
    "pytest -q |& tee out",
    "set -o pipefail; scripts/check.sh | tail",
    "python -m pytest -q | head",
    "uv run -q pytest | tail -1",
    "bash scripts/check.sh 2>&1 | tail -20",
    "timeout 600 uv run pytest | tail",
    "for i in 1 2 3; do uv run pytest -q | tail -1; done",
    "uv run --package foz-lake pytest -q | tail -3",
    "(cd /repo && uv run pytest -q) | tail -3",
    "{ scripts/check.sh; } 2>&1 | tail",
    "(cd web && ls); uv run pytest -q | tail -3",
    "uv run \\\n  pytest -q \\\n  | tail -3",
    "# don't stop\nuv run pytest -q | tail -3",
    'echo "$(uv run pytest -q | tail -1)"',
]
ALLOWED_COMMANDS = [
    "cat <<'EOF' > notes.txt\nuv run pytest -q | tail -3\nEOF\necho done",
    'uv run pytest -q -k "|" tests/x.py',
    "grep -rn pytest . | head",
    "git log --grep pytest | head",
    "gh pr checks 72 | tail -3",
    "pytest -q || echo failed",
    "scripts/check.sh > log 2>&1; echo exit=$?; tail -5 log",
    "scripts/check.sh > /tmp/log 2>&1; echo exit=$?",
    "tail -5 /tmp/log",
    "uv run pytest -q tests/x.py",
    "grep 'a|b' f; uv run pytest -q",
    "uv run pytest -q 'a|b'",
    "echo 'pytest | tail'",
    "git log --oneline | head -3",
]


def run_hook(command: str) -> subprocess.CompletedProcess[str]:
    payload = json.dumps({"tool_name": "Bash", "tool_input": {"command": command}})
    return subprocess.run(
        [sys.executable, str(HOOK)],
        input=payload,
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.parametrize("command", BLOCKED_COMMANDS)
def test_blocks_pipe_after_check_or_pytest(command: str) -> None:
    result = run_hook(command)

    assert result.returncode == EXIT_BLOCKED
    assert result.stderr.strip() == MESSAGE
    assert result.stdout == ""


@pytest.mark.parametrize("command", ALLOWED_COMMANDS)
def test_allows_commands_without_a_pipe_after_check_or_pytest(command: str) -> None:
    result = run_hook(command)

    assert result.returncode == 0
    assert result.stdout == ""
    assert result.stderr == ""


def test_allows_empty_stdin() -> None:
    result = subprocess.run(
        [sys.executable, str(HOOK)],
        input="",
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0


def test_allows_unexpected_payload_shape() -> None:
    result = subprocess.run(
        [sys.executable, str(HOOK)],
        input=json.dumps({"tool_input": {"command": ["pytest", "|", "tail"]}}),
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0
