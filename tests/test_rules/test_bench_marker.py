import shutil
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
BENCH_FILES = [
    "packages/foz_api/tests/test_bench.py",
    "packages/foz_cli/tests/test_bench.py",
]
LATENCY_TEST = (
    "packages/foz_api/tests/test_bench.py::test_rate_limiter_adds_less_than_2ms_to_p95"
)
FUNCTIONAL_PREFIX = "packages/foz_cli/tests/test_bench.py::"


def collect(*options: str) -> subprocess.CompletedProcess[str]:
    uv = shutil.which("uv")
    assert uv is not None, "uv must be on PATH"
    return subprocess.run(
        [uv, "run", "pytest", "--collect-only", "-q", *options, *BENCH_FILES],
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
    )


def node_ids(result: subprocess.CompletedProcess[str]) -> list[str]:
    return [line for line in result.stdout.splitlines() if "::" in line]


def test_default_run_skips_latency_test_and_keeps_functional_tests() -> None:
    result = collect()
    assert result.returncode == 0, result.stdout + result.stderr
    ids = node_ids(result)
    assert LATENCY_TEST not in ids
    assert ids
    assert all(node.startswith(FUNCTIONAL_PREFIX) for node in ids)


def test_bench_marker_collects_only_the_latency_test() -> None:
    result = collect("-m", "bench")
    assert result.returncode == 0, result.stdout + result.stderr
    assert node_ids(result) == [LATENCY_TEST]
