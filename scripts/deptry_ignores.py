import re
import sys
import tomllib
from pathlib import Path

TEST_GROUP = "test"


def requirement_name(spec: str) -> str:
    return re.split(r"[\s\[<>=!~;]", spec, maxsplit=1)[0]


def ignores_for(pyproject: Path, scan: str) -> str:
    data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
    configured = data.get("tool", {}).get("deptry", {}).get("per_rule_ignores", {})
    ignores = {rule: list(names) for rule, names in configured.items()}
    runtime = [requirement_name(spec) for spec in data["project"]["dependencies"]]
    group = data.get("dependency-groups", {}).get(TEST_GROUP, [])
    test = [requirement_name(spec) for spec in group if isinstance(spec, str)]
    if scan == "src":
        unused = [name for name in test if name not in runtime]
    else:
        unused = [name for name in runtime if name not in test]
    ignores["DEP002"] = list(dict.fromkeys(ignores.get("DEP002", []) + unused))
    pairs = [f"{rule}={'|'.join(names)}" for rule, names in ignores.items() if names]
    return ",".join(pairs)


def main() -> int:
    sys.stdout.write(ignores_for(Path(sys.argv[1]), sys.argv[2]) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
