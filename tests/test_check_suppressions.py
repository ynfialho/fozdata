"""scripts/check_suppressions.py against throwaway git repositories."""

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / "scripts" / "check_suppressions.py"
GIT = shutil.which("git") or "git"
SEM = "nose" + "mgrep"
LEAK = "gitleaks" + ":allow"


def entry(file: str, kind: str, code: str = "", count: int = 1) -> str:
    return (
        f'[[suppression]]\nfile = "{file}"\nkind = "{kind}"\n'
        f'code = "{code}"\ncount = {count}\nreason = "because"\n'
    )


def check(
    root: Path, files: dict[str, str], allowlist: str = ""
) -> subprocess.CompletedProcess[str]:
    subprocess.run([GIT, "init", "-q"], cwd=root, check=True)
    for name, content in {**files, "scripts/suppressions.toml": allowlist}.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    subprocess.run([GIT, "add", "-A"], cwd=root, check=True)
    return run(root)


def run(root: Path) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [sys.executable, str(SCRIPT), "--root", str(root)],
        capture_output=True,
        text=True,
        check=False,
    )
    assert "Traceback" not in result.stderr
    return result


def test_a_new_suppression_fails(tmp_path: Path) -> None:
    result = check(tmp_path, {"a.py": "import os  # noqa: F401\n"})
    assert result.returncode == 1
    assert "a.py:1: noqa F401 is not in the allowlist" in result.stderr


def test_an_allowed_suppression_passes(tmp_path: Path) -> None:
    result = check(
        tmp_path, {"a.py": "import os  # noqa: F401\n"}, entry("a.py", "noqa", "F401")
    )
    assert result.returncode == 0, result.stderr


def test_a_raised_count_fails(tmp_path: Path) -> None:
    source = "import os  # noqa: F401\nimport re  # noqa: F401\n"
    result = check(tmp_path, {"a.py": source}, entry("a.py", "noqa", "F401"))
    assert result.returncode == 1
    assert "a.py:1, 2: noqa F401 found 2 time(s), the allowlist has 1" in result.stderr


def test_each_code_on_a_line_counts(tmp_path: Path) -> None:
    source = "import os  # noqa: F401, E501\n"
    result = check(tmp_path, {"a.py": source}, entry("a.py", "noqa", "F401"))
    assert result.returncode == 1
    assert "noqa E501 is not in the allowlist" in result.stderr


@pytest.mark.parametrize(
    ("files", "count", "actual"),
    [
        ({"a.py": "import os  # noqa: F401\n"}, 2, 1),
        ({"a.py": "import os\n"}, 1, 0),
        ({}, 1, 0),
    ],
)
def test_a_stale_entry_fails(
    tmp_path: Path, files: dict[str, str], count: int, actual: int
) -> None:
    result = check(tmp_path, files, entry("a.py", "noqa", "F401", count))
    assert result.returncode == 1
    assert (
        f"a.py: stale entry noqa F401: the allowlist has {count}, found {actual}"
        in result.stderr
    )


@pytest.mark.parametrize(
    ("comment", "kind"),
    [
        ("# noqa", "noqa"),
        ("# NOQA because", "noqa"),
        ("# ruff: noqa", "file noqa"),
        ("# type: ignore", "type: ignore"),
        ("# pyright: ignore", "pyright: ignore"),
        (f"# {SEM}", SEM),
        ("# nosec", "nosec"),
        ("# deptry: ignore", "deptry: ignore"),
    ],
)
def test_a_bare_directive_is_never_allowed(
    tmp_path: Path, comment: str, kind: str
) -> None:
    result = check(tmp_path, {"a.py": f"x = 1  {comment}\n"})
    assert result.returncode == 1
    assert f"a.py:1: bare {kind} is never allowed" in result.stderr


def test_an_entry_cannot_allow_a_bare_directive(tmp_path: Path) -> None:
    result = check(tmp_path, {"a.py": "x = 1  # noqa\n"}, entry("a.py", "noqa"))
    assert result.returncode == 1
    assert "bare noqa is never allowed" in result.stderr


@pytest.mark.parametrize(
    ("comment", "label"),
    [
        ("# type: ignore[misc]", "type: ignore misc"),
        ("# pyright: ignore[reportAny]", "pyright: ignore reportAny"),
        ("# pyright: basic", "pyright basic"),
        ("# pyright: reportAny=false", "pyright reportAny=false"),
        ("# ruff: noqa: E501", "file noqa E501"),
        ("# ruff: ignore[E501]", "ruff: ignore E501"),
        ("# ruff: disable[E501]", "ruff: disable E501"),
        ("# ruff: file-ignore[E501]", "ruff: file-ignore E501"),
        ("# isort: skip_file", "isort skip_file"),
        (f"# {SEM}: some-rule", f"{SEM} some-rule"),
        ("# deptry: ignore[DEP002]", "deptry: ignore DEP002"),
        ("# nosec B603", "nosec B603"),
        ("# pragma: no cover", "pragma: no cover"),
        ("# pragma: no branch", "pragma: no branch"),
    ],
)
def test_every_python_directive_is_seen(
    tmp_path: Path, comment: str, label: str
) -> None:
    result = check(tmp_path, {"a.py": f"x = 1  {comment}\n"})
    assert result.returncode == 1
    assert f"a.py:1: {label} is not in the allowlist" in result.stderr


def test_chained_directives_are_each_counted(tmp_path: Path) -> None:
    result = check(
        tmp_path,
        {"a.py": "x = 1  # type: ignore[misc]  # noqa: E501\n"},
        entry("a.py", "type: ignore", "misc") + entry("a.py", "noqa", "E501"),
    )
    assert result.returncode == 0, result.stderr


def test_strings_and_stricter_settings_are_not_counted(tmp_path: Path) -> None:
    source = (
        "# pyright: strict\n"
        'x = "# noqa: F401  # type: ignore  # nosec"\n'
        '"""# pragma: no cover"""\n'
    )
    result = check(tmp_path, {"a.py": source})
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("name", "line", "problem"),
    [
        ("a.ts", "// eslint-disable-next-line no-console", "eslint-disable no-console"),
        ("a.tsx", "{/* eslint-disable */}", "bare eslint-disable"),
        ("a.ts", "// @ts-ignore", "@ts-ignore"),
        ("a.ts", "// @ts-expect-error: reason", "@ts-expect-error"),
        ("a.mjs", "/* @ts-nocheck */", "@ts-nocheck"),
        ("a.sql", "select 1 -- noqa: LT01", "noqa LT01"),
        ("a.sql", "select 1 --noqa", "bare noqa"),
        ("a.sh", f"x=1 # {SEM}: some-rule", f"{SEM} some-rule"),
        ("a.yml", f"a: 1 # {SEM}", f"bare {SEM}"),
        ("a.ts", f"const a = 1; // reason, {SEM}", f"bare {SEM}"),
        ("a.sql", f"select '{SEM}'", f"bare {SEM}"),
        ("a.ts", "// eslint-disable -- legacy file", "bare eslint-disable"),
        (
            "a.ts",
            "// eslint-disable-line no-console -- why",
            "eslint-disable no-console is not in",
        ),
        ("a.ts", '/* eslint no-console: "off" */', 'eslint config no-console:"off"'),
        (
            "a.sql",
            "-- sqlfluff:exclude_rules:LT01",
            "sqlfluff config exclude_rules:LT01",
        ),
        ("a.sql", "--sqlfluff:max_line_length:200", "sqlfluff config max_line_length"),
    ],
)
def test_other_source_files_are_searched(
    tmp_path: Path, name: str, line: str, problem: str
) -> None:
    result = check(tmp_path, {name: f"{line}\n"})
    assert result.returncode == 1
    assert problem in result.stderr


def test_a_semgrep_directive_in_a_python_string_counts(tmp_path: Path) -> None:
    result = check(tmp_path, {"a.py": f'y = 1\nx = "{SEM}: some-rule"\n'})
    assert result.returncode == 1
    assert f"a.py:2: {SEM} some-rule is not in the allowlist" in result.stderr


@pytest.mark.parametrize("comment", ["# noqa: F401F841", "# ruff: noqa: F401F841"])
def test_joined_codes_are_each_counted(tmp_path: Path, comment: str) -> None:
    result = check(tmp_path, {"a.py": f"x = 1  {comment}\n"})
    assert result.returncode == 1
    assert "noqa F401 is not in the allowlist" in result.stderr
    assert "noqa F841 is not in the allowlist" in result.stderr


@pytest.mark.parametrize(
    ("source", "problem"),
    [
        (
            "x\n/*\n eslint-disable no-console\n*/\n",
            "a.ts:3: eslint-disable no-console",
        ),
        ("x\n/*\n * text\n * @ts-ignore\n */\n", "a.ts:4: @ts-ignore"),
        ('x\n/* eslint\n no-console: "off"\n*/\n', "a.ts:2: eslint config"),
    ],
)
def test_directives_in_multi_line_blocks_are_found(
    tmp_path: Path, source: str, problem: str
) -> None:
    result = check(tmp_path, {"a.ts": source})
    assert result.returncode == 1
    assert problem in result.stderr


@pytest.mark.parametrize(
    "name",
    ["a.md", "a.toml", "Dockerfile", ".env.example", "tests/test_rules/examples/a.py"],
)
def test_the_gitleaks_marker_is_refused_in_any_tracked_file(
    tmp_path: Path, name: str
) -> None:
    result = check(tmp_path, {name: f"a\nkey = 1 # {LEAK}\n"})
    assert result.returncode == 1
    assert f"{name}:2: {LEAK} is never allowed" in result.stderr


def test_rule_examples_and_untracked_files_are_skipped(tmp_path: Path) -> None:
    result = check(tmp_path, {"tests/test_rules/examples/a.py": "x = 1  # noqa\n"})
    assert result.returncode == 0, result.stderr
    (tmp_path / "untracked.py").write_text("x = 1  # noqa\n")
    assert run(tmp_path).returncode == 0


@pytest.mark.parametrize(
    ("allowlist", "message"),
    [
        ("[[suppression]\n", "cannot read the allowlist"),
        (entry("a.py", "noqa", "F401", 0), "count must be a positive integer"),
        (entry("a.py", "noqa", "F401").replace("because", " "), "reason must be"),
        (entry("a.py", "noqa", "F401") + "extra = 1\n", "unknown field(s) extra"),
        (entry("a.py", "noqa", "F401") * 2, "duplicate entry a.py: noqa F401"),
        ('[[suppression]]\nfile = 1\nkind = "noqa"\n', "must be strings"),
    ],
)
def test_a_malformed_allowlist_fails(
    tmp_path: Path, allowlist: str, message: str
) -> None:
    result = check(tmp_path, {"a.py": "import os  # noqa: F401\n"}, allowlist)
    assert result.returncode == 1
    assert message in result.stderr


def test_the_real_repository_passes() -> None:
    result = run(REPO)
    assert result.returncode == 0, result.stderr
