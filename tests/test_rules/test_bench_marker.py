import shutil
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
BENCH_FILES = [
    "packages/foz_api/tests/test_bench.py",
    "packages/foz_cli/tests/test_bench.py",
]
NO_TESTS_COLLECTED = 5


def collect(marker: str) -> subprocess.CompletedProcess[str]:
    uv = shutil.which("uv")
    assert uv is not None, "uv must be on PATH"
    return subprocess.run(
        [uv, "run", "pytest", "--collect-only", "-q", "-m", marker, *BENCH_FILES],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    )


def test_default_run_collects_no_bench_test() -> None:
    result = collect("not bench")
    collected = [line for line in result.stdout.splitlines() if "::" in line]
    assert collected == []
    assert result.returncode == NO_TESTS_COLLECTED, result.stdout + result.stderr


def test_bench_marker_collects_both_bench_files() -> None:
    result = collect("bench")
    assert result.returncode == 0, result.stdout + result.stderr
    for path in BENCH_FILES:
        assert any(line.startswith(f"{path}::") for line in result.stdout.splitlines())
