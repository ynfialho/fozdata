"""Fail on lint and type suppressions that the committed allowlist does not cover.

A suppression is identified by its file and its literal text, from the directive
word to the end of the comment, with whitespace normalised, so any edit to it
needs a new entry. Tracked Python files are read with ``tokenize``, so a
directive inside a string does not count, except for the semgrep and coverage
directives, which those tools honour in raw source. Tracked TypeScript,
JavaScript, SQL, shell and YAML files are searched whole, so a string that looks
like a directive counts too. ``tests/test_rules/examples`` is not read.

``scripts/suppressions.toml`` holds one ``[[suppression]]`` table per file and
``directive``, with a ``count`` and a one-line ``reason``. An entry can be added
only as a reviewed change to that file (``scripts/check_pr_files.py`` forces a
PR to list it), and stale entries fail. A directive that names no code is never
allowed, nor is ``type: ignore`` before the first code of a Python file.

Usage:
    check_suppressions.py [--root DIR] [--allowlist FILE]
"""

import argparse
import io
import re
import shutil
import subprocess
import sys
import tokenize
import tomllib
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

from check_no_comments import read_source

REPO_ROOT = Path(__file__).resolve().parent.parent
ALLOWLIST = Path("scripts/suppressions.toml")
EXCLUDED = "tests/test_rules/examples/"
PYTHON_SUFFIXES = frozenset({".py", ".pyi"})
BLOCK_COMMENT_SUFFIXES = frozenset(
    {".ts", ".tsx", ".mts", ".cts", ".js", ".jsx", ".mjs", ".cjs", ".sql"}
)
TEXT_SUFFIXES = BLOCK_COMMENT_SUFFIXES | {".sh", ".yaml", ".yml"}
GIT_MISSING = "git is required to list the tracked files"
ENTRY_KEYS = frozenset({"file", "directive", "count", "reason"})
NOT_CODE = frozenset(
    {
        tokenize.COMMENT,
        tokenize.NL,
        tokenize.NEWLINE,
        tokenize.INDENT,
        tokenize.DEDENT,
        tokenize.ENDMARKER,
    }
)


class Directive(NamedTuple):
    found: re.Pattern[str]
    named: re.Pattern[str]


def directive(before: str, word: str, names: str = "") -> Directive:
    return Directive(
        re.compile(rf"{before}(?P<d>(?i:{word}))"),
        re.compile(rf"(?i:{word}){names}"),
    )


TYPE_IGNORE = re.compile(r"type\s*:\s*ignore")
HASH = r"#\s*"
RUFF_CODE = r"\s*:\s*[A-Z]+[0-9]"
BRACKET = r"\s*\[\s*[^\]\s]"
SEMGREP = directive(r"(?<!\w)", "nose" + r"m(?:grep)?(?!\w)", r"\s*:\s*\S")
PYTHON_COMMENT = (
    directive(HASH, r"(?:ruff|flake8)\s*:\s*noqa(?!\w)", RUFF_CODE),
    directive(HASH, r"noqa(?!\w)", RUFF_CODE),
    directive(HASH, r"(?:ruff\s*:\s*)?isort\s*:\s*(?:skip_file|skip|off)"),
    directive(HASH, r"ruff\s*:\s*(?:ignore|file-ignore|disable)(?![\w-])", BRACKET),
    directive(HASH, r"(?:type|pyright|deptry)\s*:\s*ignore(?!\w)", BRACKET),
    directive(
        HASH,
        r"pyright\s*:(?!\s*ignore)(?=[^#]*?"
        r"(?:\b(?:basic|off|standard)\b|=\s*(?:false|none|warning|information)))",
    ),
    directive(HASH, r"nosec(?!\w)", r"[\s:]+B\d"),
)
PYTHON_SOURCE = (SEMGREP, directive(HASH, r"pragma[:\s]?\s*no\s*(?:cover|branch)"))
TEXT = (
    SEMGREP,
    directive("", r"eslint-disable(?:-next-line|-line)?(?![\w-])", r"\s+(?!--)[^\s]"),
    directive(r"/\*\s*", r"eslint\s"),
    directive("", r"@ts-(?:ignore|expect-error|nocheck)\b"),
    directive(r"(?://|/\*|--|#)\s*", r"noqa(?!\w)", r"\s*:\s*\S"),
    directive(r"--\s*", r"sqlfluff\s*:", r"\s*\S"),
)


class Found(NamedTuple):
    file: str
    directive: str
    line: int
    refusal: str


def search(
    text: str, table: tuple[Directive, ...], blocks: bool = False
) -> Iterator[tuple[int, str, str]]:
    for pattern, named in table:
        for match in pattern.finditer(text):
            start = match.start("d")
            end = -1
            if blocks and text.rfind("/*", 0, start) > text.rfind("*/", 0, start):
                end = text.find("*/", start)
            if end < 0:
                end = text.find("\n", start)
            literal = " ".join(text[start : end if end >= 0 else None].split())
            refusal = "" if named.match(literal) else "names no code"
            yield text.count("\n", 0, start) + 1, literal, refusal


def scan_python(path: Path, name: str) -> Iterator[Found]:
    text = read_source(path)
    code_seen = False
    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        code_seen = code_seen or token.type not in NOT_CODE
        if token.type != tokenize.COMMENT:
            continue
        for _, literal, refusal in search(token.string, PYTHON_COMMENT):
            file_wide = not code_seen and TYPE_IGNORE.match(literal)
            why = "applies to the whole file" if file_wide else refusal
            yield Found(name, literal, token.start[0], why)
    for line, literal, refusal in search(text, PYTHON_SOURCE):
        yield Found(name, literal, line, refusal)


def scan_text(path: Path, name: str) -> Iterator[Found]:
    text = path.read_text(encoding="utf-8", errors="replace")
    blocks = path.suffix in BLOCK_COMMENT_SUFFIXES
    for line, literal, refusal in search(text, TEXT, blocks):
        yield Found(name, literal, line, refusal)


def tracked_files(root: Path) -> list[str]:
    git = shutil.which("git")
    if git is None:
        raise SystemExit(GIT_MISSING)
    result = subprocess.run(  # noqa: S603
        [git, "ls-files", "-z", "--cached"],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        sys.stderr.write(result.stderr.decode(errors="replace"))
        raise SystemExit(result.returncode)
    names = result.stdout.decode().split("\0")
    return sorted({name for name in names if name and not name.startswith(EXCLUDED)})


def scan(root: Path) -> tuple[list[Found], list[str]]:
    found: list[Found] = []
    problems: list[str] = []
    for name in tracked_files(root):
        path = root / name
        suffix = path.suffix
        if suffix not in PYTHON_SUFFIXES | TEXT_SUFFIXES or not path.is_file():
            continue
        scanner = scan_python if suffix in PYTHON_SUFFIXES else scan_text
        try:
            found.extend(scanner(path, name))
        except (UnicodeDecodeError, SyntaxError, tokenize.TokenError) as error:
            problems.append(f"{name}: cannot tokenize: {error}")
    return found, problems


def load_allowlist(path: Path) -> tuple[dict[tuple[str, str], int], list[str]]:
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        return {}, [f"{path}: cannot read the allowlist: {error}"]
    allowed: dict[tuple[str, str], int] = {}
    problems: list[str] = []
    for entry in data.get("suppression", []):
        file, literal = entry.get("file"), entry.get("directive")
        count, reason = entry.get("count"), str(entry.get("reason", "")).strip()
        if (
            set(entry) ^ ENTRY_KEYS
            or not (isinstance(file, str) and isinstance(literal, str))
            or type(count) is not int
            or count < 1
            or not reason
            or "\n" in reason
        ):
            problems.append(
                f"{path}: an entry needs exactly file, directive, a positive count "
                f"and a one-line reason: {entry}"
            )
        elif (file, literal) in allowed:
            problems.append(f"{path}: duplicate entry {file}: {literal}")
        else:
            allowed[file, literal] = count
    return allowed, problems


def compare(found: list[Found], allowed: dict[tuple[str, str], int]) -> Iterator[str]:
    lines: dict[tuple[str, str], list[int]] = {}
    for item in sorted(found):
        if item.refusal:
            yield (
                f"{item.file}:{item.line}: `{item.directive}` is never allowed: "
                f"it {item.refusal}"
            )
        else:
            lines.setdefault((item.file, item.directive), []).append(item.line)
    for (file, literal), at in lines.items():
        count = allowed.get((file, literal), 0)
        if len(at) > count:
            where = ", ".join(map(str, at))
            yield (
                f"{file}:{where}: `{literal}` found {len(at)} time(s), "
                f"the allowlist has {count}"
            )
    for (file, literal), count in sorted(allowed.items()):
        actual = len(lines.get((file, literal), []))
        if actual < count:
            yield (
                f"{file}: stale entry `{literal}`: the allowlist has {count}, "
                f"found {actual}; lower or remove it"
            )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Fail on new lint suppressions.")
    parser.add_argument("--root", type=Path, default=REPO_ROOT)
    parser.add_argument("--allowlist", type=Path)
    args = parser.parse_args(argv)
    root: Path = args.root
    allowlist: Path = args.allowlist or root / ALLOWLIST
    allowed, problems = load_allowlist(allowlist)
    if not problems:
        found, problems = scan(root)
        problems += compare(found, allowed)
    for problem in problems:
        sys.stderr.write(problem + "\n")
    if problems:
        sys.stderr.write(
            f"{len(problems)} problem(s) found. Fix the code instead of suppressing "
            f"the rule; the allowlist is {ALLOWLIST}.\n"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
