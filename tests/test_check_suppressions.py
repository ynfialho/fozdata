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
COVER = "pragma" + ": no cover"
BRANCH = "pragma" + ": no branch"


def entry(file: str, directive: str, count: int = 1) -> str:
    return (
        f"[[suppression]]\nfile = '{file}'\ndirective = '{directive}'\n"
        f'count = {count}\nreason = "because"\n'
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


def refused(root: Path, files: dict[str, str], allowlist: str = "") -> str:
    result = check(root, files, allowlist)
    assert result.returncode == 1, result.stderr
    return result.stderr


def passes(root: Path, files: dict[str, str], allowlist: str = "") -> None:
    result = check(root, files, allowlist)
    assert result.returncode == 0, result.stderr


NOQA = entry("a.py", "noqa: F401")


def test_a_new_suppression_fails(tmp_path: Path) -> None:
    error = refused(tmp_path, {"a.py": "import os  # noqa: F401\n"})
    assert "a.py:1: `noqa: F401` found 1 time(s), the allowlist has 0" in error


def test_an_allowed_suppression_passes(tmp_path: Path) -> None:
    passes(
        tmp_path, {"a.py": "import os  #  noqa:  F401\n"}, entry("a.py", "noqa: F401")
    )


def test_a_raised_count_fails(tmp_path: Path) -> None:
    source = "import os  # noqa: F401\nimport re  # noqa: F401\n"
    error = refused(tmp_path, {"a.py": source}, NOQA)
    assert "a.py:1, 2: `noqa: F401` found 2 time(s), the allowlist has 1" in error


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
    error = refused(tmp_path, files, entry("a.py", "noqa: F401", count))
    assert (
        f"a.py: stale entry `noqa: F401`: the allowlist has {count}, found {actual}"
        in error
    )


@pytest.mark.parametrize(
    "comment",
    [
        "# noqa",
        "# NOQA because",
        "# ruff: noqa",
        "# type: ignore",
        "# pyright: ignore",
        "# ruff: ignore",
        "# deptry: ignore",
        f"# {SEM}",
        "# nosec",
    ],
)
def test_a_bare_directive_is_never_allowed(tmp_path: Path, comment: str) -> None:
    literal = comment.removeprefix("# ")
    error = refused(
        tmp_path, {"a.py": f"y = 1\nx = 1  {comment}\n"}, entry("a.py", literal)
    )
    assert f"a.py:2: `{literal}` is never allowed: it names no code" in error


@pytest.mark.parametrize(
    "literal",
    [
        "type: ignore[misc]",
        "pyright: ignore[reportAny]",
        "pyright: basic",
        "pyright: reportAny=false",
        "ruff: noqa: E501",
        "ruff: ignore[E501]",
        "ruff: disable[E501]",
        "ruff: file-ignore[E501]",
        "isort: skip_file",
        "deptry: ignore[DEP002]",
        f"{SEM}: some-rule",
        "nosec B603",
        COVER,
        BRANCH,
    ],
)
def test_every_python_directive_is_seen(tmp_path: Path, literal: str) -> None:
    files = {"a.py": f"y = 1\nx = 1  # {literal}\n"}
    error = refused(tmp_path, files)
    assert f"a.py:2: `{literal}` found 1 time(s)" in error
    passes(tmp_path, files, entry("a.py", literal))


def test_chained_directives_are_each_counted(tmp_path: Path) -> None:
    passes(
        tmp_path,
        {"a.py": "y = 2\nx = 1  # type: ignore[misc]  # noqa: E501\n"},
        entry("a.py", "type: ignore[misc] # noqa: E501") + entry("a.py", "noqa: E501"),
    )


@pytest.mark.parametrize(
    ("name", "allowed", "source"),
    [
        ("a.py", "noqa: F401", "x = 1  # noqa: F401, E501"),
        ("a.py", "noqa: F401", "x = 1  # noqa: F401F841"),
        ("a.py", "noqa: F401", "x = 1  # noqa: F401,, E501"),
        ("a.py", "noqa: F401", "x = 1  # ruff: noqa: F401"),
        ("a.ts", "eslint-disable a/b", "// eslint-disable a/*"),
        ("a.ts", "eslint-disable a", '// eslint-disable a, "b"'),
        ("a.ts", "eslint-disable a", "/* eslint-disable a,\n b */"),
        ("a.ts", "eslint-disable-next-line a", "// eslint-disable a"),
        ("a.ts", 'eslint a: "off"', '/* eslint a: "off",\n b: "off" */'),
        ("a.sql", "noqa: LT01", "select 1 -- noqa: LT01,CP01"),
    ],
)
def test_editing_an_allowed_directive_fails(
    tmp_path: Path, name: str, allowed: str, source: str
) -> None:
    error = refused(tmp_path, {name: f"{source}\n"}, entry(name, allowed))
    assert "found 1 time(s), the allowlist has 0" in error
    assert f"stale entry `{allowed}`" in error


@pytest.mark.parametrize(
    "source",
    [
        "# type: ignore[misc]\nimport os\n",
        '#!/usr/bin/env python\n\n# type: ignore[misc]\n"""Doc."""\n',
    ],
)
def test_a_file_wide_type_ignore_is_refused(tmp_path: Path, source: str) -> None:
    error = refused(tmp_path, {"a.py": source}, entry("a.py", "type: ignore[misc]"))
    assert "is never allowed: it applies to the whole file" in error


def test_strings_and_stricter_settings_are_not_counted(tmp_path: Path) -> None:
    source = '# pyright: strict\nx = "# noqa: F401  # type: ignore  # nosec"\n'
    passes(tmp_path, {"a.py": source})


@pytest.mark.parametrize("literal", [f"{SEM}: some-rule", COVER, BRANCH])
def test_raw_source_directives_count_inside_python_strings(
    tmp_path: Path, literal: str
) -> None:
    error = refused(tmp_path, {"a.py": f'y = 1\nx = "# {literal}"\n'})
    assert f"a.py:2: `{literal}" in error


@pytest.mark.parametrize(
    "line",
    [
        f"// biome-ignore lint: {SEM[:5]}icolon",
        f"const key = 'Ab3{SEM[:5]}Qz9';",
        f"const key = 'x+{SEM}antics';",
    ],
)
def test_words_that_only_contain_the_semgrep_directive_do_not_count(
    tmp_path: Path, line: str
) -> None:
    passes(tmp_path, {"a.ts": f"{line}\n", "a.py": f"# {line}\n"})


@pytest.mark.parametrize(
    ("name", "line", "problem"),
    [
        ("a.ts", "// eslint-disable-next-line no-console", "found 1 time(s)"),
        ("a.tsx", "{/* eslint-disable */}", "`eslint-disable` is never allowed"),
        ("a.ts", "// eslint-disable -- legacy", "-- legacy` is never allowed"),
        ("a.ts", "// @ts-ignore", "`@ts-ignore` found"),
        ("a.ts", "// @ts-expect-error: reason", "`@ts-expect-error: reason` found"),
        ("a.mjs", "/* @ts-nocheck */", "`@ts-nocheck` found"),
        ("a.ts", '/* eslint no-console: "off" */', '`eslint no-console: "off"` found'),
        ("a.sql", "select 1 --noqa", "`noqa` is never allowed"),
        ("a.sql", "-- sqlfluff:exclude_rules:LT01", "`sqlfluff:exclude_rules:LT01`"),
        ("a.sh", f"x=1 # {SEM}: some-rule", f"`{SEM}: some-rule` found"),
        ("a.yml", f"a: 1 # {SEM}", f"`{SEM}` is never allowed"),
        ("a.sql", f"select '{SEM}'", "is never allowed"),
    ],
)
def test_other_source_files_are_searched(
    tmp_path: Path, name: str, line: str, problem: str
) -> None:
    assert problem in refused(tmp_path, {name: f"{line}\n"})


@pytest.mark.parametrize(
    ("source", "problem"),
    [
        (
            "x\n/*\n eslint-disable a,\n b\n*/\n",
            "a.ts:3: `eslint-disable a, b`",
        ),
        ("x\n/*\n * text\n * @ts-ignore\n */\n", "a.ts:4: `@ts-ignore`"),
        ('x\n/* eslint\n a: "off"\n*/\n', 'a.ts:2: `eslint a: "off"`'),
    ],
)
def test_directives_in_multi_line_blocks_are_found(
    tmp_path: Path, source: str, problem: str
) -> None:
    assert problem in refused(tmp_path, {"a.ts": source})


def test_rule_examples_and_untracked_files_are_skipped(tmp_path: Path) -> None:
    passes(tmp_path, {"tests/test_rules/examples/a.py": "x = 1  # noqa\n"})
    (tmp_path / "untracked.py").write_text("x = 1  # noqa\n")
    assert run(tmp_path).returncode == 0


@pytest.mark.parametrize(
    ("allowlist", "message"),
    [
        ("[[suppression]\n", "cannot read the allowlist"),
        (entry("a.py", "noqa: F401", 0), "an entry needs exactly"),
        (NOQA.replace("because", " "), "an entry needs exactly"),
        (NOQA + "extra = 1\n", "an entry needs exactly"),
        ('[[suppression]]\nfile = 1\ndirective = "noqa"\n', "an entry needs exactly"),
        (NOQA * 2, "duplicate entry a.py: noqa: F401"),
    ],
)
def test_a_malformed_allowlist_fails(
    tmp_path: Path, allowlist: str, message: str
) -> None:
    assert message in refused(tmp_path, {"a.py": "x = 1\n"}, allowlist)


def test_the_real_repository_passes() -> None:
    result = run(REPO)
    assert result.returncode == 0, result.stderr
