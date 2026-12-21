"""scripts/deptry_ignores.py: the DEP002 ignores each deptry scan receives."""

import importlib.util
from pathlib import Path
from types import ModuleType

import pytest

REPO = Path(__file__).resolve().parents[1]

WITH_IGNORES_AND_TEST_GROUP = """
[project]
name = "foz-demo"
version = "0.0.0"
dependencies = ["fastapi>=0.115", "foz-common", "psycopg[binary]>=3.2", "uvicorn>=0.32"]

[dependency-groups]
test = ["pytest>=8.3", "respx>=0.21"]

[tool.deptry.per_rule_ignores]
DEP002 = ["uvicorn"]
"""

PLAIN = """
[project]
name = "foz-plain"
version = "0.0.0"
dependencies = ["pydantic>=2.9"]
"""

RUNTIME_AND_TEST_GROUP = """
[project]
name = "foz-both"
version = "0.0.0"
dependencies = ["foz-common"]

[dependency-groups]
test = ["foz-common", "pytest>=8.3"]
"""

TEST_GROUP_ONLY = """
[project]
name = "foz-tests-only"
version = "0.0.0"
dependencies = []

[dependency-groups]
test = ["pytest>=8.3"]
"""


def load_helper() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "deptry_ignores", REPO / "scripts" / "deptry_ignores.py"
    )
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


helper = load_helper()


def write_member(tmp_path: Path, text: str) -> Path:
    pyproject = tmp_path / "pyproject.toml"
    pyproject.write_text(text, encoding="utf-8")
    return pyproject


@pytest.mark.parametrize(
    ("text", "scan", "expected"),
    [
        (WITH_IGNORES_AND_TEST_GROUP, "src", "DEP002=uvicorn|pytest|respx"),
        (
            WITH_IGNORES_AND_TEST_GROUP,
            "tests",
            "DEP002=uvicorn|fastapi|foz-common|psycopg",
        ),
        (PLAIN, "src", ""),
        (PLAIN, "tests", "DEP002=pydantic"),
        (TEST_GROUP_ONLY, "src", "DEP002=pytest"),
        (TEST_GROUP_ONLY, "tests", ""),
        (RUNTIME_AND_TEST_GROUP, "src", "DEP002=pytest"),
        (RUNTIME_AND_TEST_GROUP, "tests", ""),
    ],
    ids=[
        "ignores-and-test-group-src",
        "ignores-and-test-group-tests",
        "no-ignores-src",
        "no-ignores-tests",
        "test-group-only-src",
        "test-group-only-tests",
        "runtime-and-test-group-src",
        "runtime-and-test-group-tests",
    ],
)
def test_ignores_per_scan(tmp_path: Path, text: str, scan: str, expected: str) -> None:
    pyproject = write_member(tmp_path, text)
    assert helper.ignores_for(pyproject, scan) == expected
