"""Run deptry on each workspace member twice: src as runtime, tests with the test group."""

import re
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEST_GROUP = "test"


def requirement_name(spec: str) -> str:
    return re.split(r"[\s\[<>=!~;]", spec, maxsplit=1)[0]


def members() -> list[Path]:
    return sorted([*ROOT.glob("packages/foz_*/pyproject.toml"), *ROOT.glob("sources/*/pyproject.toml")])


def scan(member: Path, target: Path, ignores: dict[str, list[str]], extra: list[str]) -> int:
    pairs = [f"{rule}={'|'.join(names)}" for rule, names in ignores.items() if names]
    args = [sys.executable, "-m", "deptry", str(target), "--config", str(member), "--no-ansi", *extra]
    if pairs:
        args += ["--per-rule-ignores", ",".join(pairs)]
    print(f"==> deptry {target.relative_to(ROOT)}", flush=True)
    return subprocess.run(args, cwd=ROOT, check=False).returncode


def main() -> int:
    failed = False
    for pyproject in members():
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        runtime = [requirement_name(d) for d in data["project"].get("dependencies", [])]
        test = [requirement_name(d) for d in data.get("dependency-groups", {}).get(TEST_GROUP, []) if isinstance(d, str)]
        configured = data.get("tool", {}).get("deptry", {}).get("per_rule_ignores", {})
        base = {rule: list(names) for rule, names in configured.items()}

        src_ignores = {rule: list(names) for rule, names in base.items()}
        src_ignores["DEP002"] = src_ignores.get("DEP002", []) + test
        code = scan(pyproject, pyproject.parent / "src", src_ignores, [])
        failed = failed or code != 0

        tests = pyproject.parent / "tests"
        if tests.is_dir():
            tests_ignores = {rule: list(names) for rule, names in base.items()}
            tests_ignores["DEP002"] = tests_ignores.get("DEP002", []) + runtime
            code = scan(pyproject, tests, tests_ignores, ["--non-dev-dependency-groups", TEST_GROUP])
            failed = failed or code != 0

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
