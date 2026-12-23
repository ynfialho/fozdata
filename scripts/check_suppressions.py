"""Fail on lint and type suppressions that the committed allowlist does not cover.

Tracked Python files are read with ``tokenize``, so only real comments count.
Tracked TypeScript, JavaScript, SQL, shell and YAML files are searched line by
line for a comment marker followed by a directive. The deliberate violations in
``tests/test_rules/examples`` are not read.

``scripts/suppressions.toml`` holds one ``[[suppression]]`` table per file,
``kind`` and ``code``, with a ``count`` and a one-line ``reason``. The counts
must match the files exactly, so the list shrinks when a suppression goes away.
A directive that names no code is never allowed, except for the kinds that
cannot name one (``CODELESS``).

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
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple

from check_no_comments import read_source

REPO_ROOT = Path(__file__).resolve().parent.parent
ALLOWLIST = Path("scripts/suppressions.toml")
EXCLUDED = "tests/test_rules/examples/"
PYTHON_SUFFIXES = frozenset({".py", ".pyi"})
TEXT_SUFFIXES = frozenset(
    {".ts", ".tsx", ".mts", ".cts", ".js", ".jsx", ".mjs", ".cjs"}
    | {".sql", ".sh", ".yaml", ".yml"}
)
CODELESS = frozenset(
    {
        "pragma: no cover",
        "pragma: no branch",
        "@ts-ignore",
        "@ts-expect-error",
        "@ts-nocheck",
    }
)
GIT_MISSING = "git is required to list the tracked files"
ENTRY_KEYS = frozenset({"file", "kind", "code", "count", "reason"})
RUFF_CODES = r"[A-Z]+[0-9]+(?:[\s,]+[A-Z]+[0-9]+)*"
NAMES = r"[\w./-]+(?:\s*,\s*[\w./-]+)*"

PYTHON_DIRECTIVES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "noqa",
        re.compile(rf"(?i:#\s*noqa(?!\w))(?:\s*:\s*(?P<codes>{RUFF_CODES}))?"),
    ),
    (
        "file noqa",
        re.compile(
            rf"(?i:#\s*(?:ruff|flake8)\s*:\s*noqa(?!\w))"
            rf"(?:\s*:\s*(?P<codes>{RUFF_CODES}))?"
        ),
    ),
    ("ruff: ignore", re.compile(r"#\s*ruff\s*:\s*ignore\b(?:\[(?P<codes>[^\]]*)\])?")),
    (
        "ruff: file-ignore",
        re.compile(r"#\s*ruff\s*:\s*file-ignore\b(?:\[(?P<codes>[^\]]*)\])?"),
    ),
    (
        "ruff: disable",
        re.compile(r"#\s*ruff\s*:\s*disable\b(?:\[(?P<codes>[^\]]*)\])?"),
    ),
    (
        "isort",
        re.compile(r"#\s*(?:ruff\s*:\s*)?isort\s*:\s*(?P<codes>skip_file|skip|off)\b"),
    ),
    (
        "type: ignore",
        re.compile(r"#\s*type\s*:\s*ignore(?!\w)(?:\s*\[(?P<codes>[^\]]*)\])?"),
    ),
    (
        "pyright: ignore",
        re.compile(r"#\s*pyright\s*:\s*ignore(?!\w)(?:\s*\[(?P<codes>[^\]]*)\])?"),
    ),
    (
        "nosemgrep",
        re.compile(
            rf"(?i:(?<![\w-])nosem(?:grep)?(?!\w))(?:\s*:\s*(?P<codes>{NAMES}))?"
        ),
    ),
    (
        "nosec",
        re.compile(r"#\s*nosec(?!\w)(?:[\s:]+(?P<codes>B\d+(?:[\s,]+B\d+)*))?"),
    ),
    ("pragma: no cover", re.compile(r"(?i:#\s*pragma[:\s]?\s*no\s*cover)")),
    ("pragma: no branch", re.compile(r"(?i:#\s*pragma[:\s]?\s*no\s*branch)")),
)
PYRIGHT_SETTINGS = re.compile(r"#\s*pyright\s*:(?!\s*ignore)(?P<settings>[^#]*)")
PYRIGHT_RELAXATION = re.compile(
    r"basic|off|standard|\w+=(?:false|none|warning|information)"
)

MARKER = r"(?://|/\*|--|\#)\s*"
TEXT_DIRECTIVES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        "eslint-disable",
        re.compile(
            r"(?://|/\*)\s*eslint-disable(?:-next-line|-line)?(?![\w-])"
            r"(?:[ \t]+(?P<codes>[@\w/-]+(?:\s*,\s*[@\w/-]+)*))?"
        ),
    ),
    ("@ts-ignore", re.compile(r"(?://|/\*)[\s*]*@ts-ignore\b")),
    ("@ts-expect-error", re.compile(r"(?://|/\*)[\s*]*@ts-expect-error\b")),
    ("@ts-nocheck", re.compile(r"(?://|/\*)[\s*]*@ts-nocheck\b")),
    (
        "noqa",
        re.compile(
            rf"(?i:{MARKER}noqa(?!\w))"
            r"(?:\s*:\s*(?P<codes>[\w.=]+(?:\s*,\s*[\w.]+)*))?"
        ),
    ),
    (
        "nosemgrep",
        re.compile(rf"(?i:{MARKER}nosem(?:grep)?(?!\w))(?:\s*:\s*(?P<codes>{NAMES}))?"),
    ),
)


class Key(NamedTuple):
    file: str
    kind: str
    code: str

    def label(self) -> str:
        return f"{self.kind} {self.code}".rstrip()


@dataclass(frozen=True)
class Found:
    key: Key
    line: int


def directives(
    text: str, table: tuple[tuple[str, re.Pattern[str]], ...]
) -> Iterator[tuple[str, str]]:
    for kind, pattern in table:
        for match in pattern.finditer(text):
            codes = match.groupdict().get("codes") or ""
            for code in [c for c in re.split(r"[\s,]+", codes) if c] or [""]:
                yield kind, code


def pyright_relaxations(comment: str) -> Iterator[tuple[str, str]]:
    for match in PYRIGHT_SETTINGS.finditer(comment):
        for setting in match["settings"].split(","):
            compact = "".join(setting.split())
            if PYRIGHT_RELAXATION.fullmatch(compact):
                yield "pyright", compact


def scan_python(path: Path, name: str) -> Iterator[Found]:
    source = io.StringIO(read_source(path))
    for token in tokenize.generate_tokens(source.readline):
        if token.type != tokenize.COMMENT:
            continue
        for kind, code in (
            *directives(token.string, PYTHON_DIRECTIVES),
            *pyright_relaxations(token.string),
        ):
            yield Found(Key(name, kind, code), token.start[0])


def scan_text(path: Path, name: str) -> Iterator[Found]:
    text = path.read_text(encoding="utf-8", errors="replace")
    for line, content in enumerate(text.splitlines(), start=1):
        for kind, code in directives(content, TEXT_DIRECTIVES):
            yield Found(Key(name, kind, code), line)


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


def scan(root: Path) -> tuple[dict[Key, list[int]], list[str]]:
    found: dict[Key, list[int]] = {}
    problems: list[str] = []
    for name in tracked_files(root):
        path = root / name
        suffix = path.suffix
        if suffix not in PYTHON_SUFFIXES | TEXT_SUFFIXES or not path.is_file():
            continue
        scanner = scan_python if suffix in PYTHON_SUFFIXES else scan_text
        try:
            for item in scanner(path, name):
                found.setdefault(item.key, []).append(item.line)
        except (UnicodeDecodeError, SyntaxError, tokenize.TokenError) as error:
            problems.append(f"{name}: cannot tokenize: {error}")
    return found, problems


def parse_entry(entry: dict[str, object]) -> tuple[Key, int] | str:
    unknown = sorted(set(entry) - ENTRY_KEYS)
    if unknown:
        return f"unknown field(s) {', '.join(unknown)}"
    file, kind, code = entry.get("file"), entry.get("kind"), entry.get("code", "")
    count, reason = entry.get("count"), entry.get("reason")
    if not (isinstance(file, str) and isinstance(kind, str) and isinstance(code, str)):
        return "file, kind and code must be strings"
    key = Key(file, kind, code)
    name = f"{file}: {key.label()}"
    if not code and kind not in CODELESS:
        return f"{name}: bare {kind} is never allowed"
    if type(count) is not int or count < 1:
        return f"{name}: count must be a positive integer"
    if not isinstance(reason, str) or not reason.strip() or "\n" in reason.strip():
        return f"{name}: reason must be one non-empty line"
    return key, count


def load_allowlist(path: Path) -> tuple[dict[Key, int], list[str]]:
    try:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, tomllib.TOMLDecodeError) as error:
        return {}, [f"{path}: cannot read the allowlist: {error}"]
    allowed: dict[Key, int] = {}
    problems: list[str] = []
    for entry in data.get("suppression", []):
        parsed = parse_entry(entry)
        if isinstance(parsed, str):
            problems.append(f"{path}: {parsed}")
            continue
        key, count = parsed
        if key in allowed:
            problems.append(f"{path}: duplicate entry {key.file}: {key.label()}")
        allowed[key] = count
    return allowed, problems


def compare(found: dict[Key, list[int]], allowed: dict[Key, int]) -> Iterator[str]:
    for key, lines in sorted(found.items()):
        where = ", ".join(str(line) for line in lines)
        if not key.code and key.kind not in CODELESS:
            yield f"{key.file}:{where}: bare {key.kind} is never allowed; name the code"
        elif key not in allowed:
            yield f"{key.file}:{where}: {key.label()} is not in the allowlist"
        elif len(lines) > allowed[key]:
            yield (
                f"{key.file}:{where}: {key.label()} found {len(lines)} time(s), "
                f"the allowlist has {allowed[key]}"
            )
    for key, count in sorted(allowed.items()):
        actual = len(found.get(key, []))
        if actual < count:
            yield (
                f"{key.file}: stale entry {key.label()}: the allowlist has {count}, "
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
