"""Fail on lint and type suppressions that the committed allowlist does not cover.

Tracked Python files are read with ``tokenize``, so a directive inside a string
does not count. The semgrep directive is the exception: semgrep honours it on
any line, so Python source is searched whole for it. Tracked TypeScript,
JavaScript, SQL, shell and YAML files are searched whole, so a string that
looks like a directive counts too. The deliberate violations in
``tests/test_rules/examples`` are not read. The gitleaks inline allow marker is
refused in every tracked file and cannot be allowlisted.

``scripts/suppressions.toml`` holds one ``[[suppression]]`` table per file,
``kind`` and ``code``, with a ``count`` and a one-line ``reason``. An entry can
be added only as a reviewed change to that file (``scripts/check_pr_files.py``
forces a PR to list it), and stale entries fail. A directive that names no code
is never allowed, except for the kinds that cannot name one (``CODELESS``).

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
GITLEAKS_MARKER = b"gitleaks" + b":allow"
SEMGREP = "nose" + "m"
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
RUFF_CODES = r"(?:[A-Z]+[0-9]+[\s,]*)+"
JOINED_CODES = re.compile(r"(?:[A-Z]+[0-9]+){2,}")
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
        "nosec",
        re.compile(r"#\s*nosec(?!\w)(?:[\s:]+(?P<codes>B\d+(?:[\s,]+B\d+)*))?"),
    ),
    (
        "deptry: ignore",
        re.compile(r"#\s*deptry\s*:\s*ignore(?!\w)(?:\s*\[(?P<codes>[^\]]*)\])?"),
    ),
    ("pragma: no cover", re.compile(r"(?i:#\s*pragma[:\s]?\s*no\s*cover)")),
    ("pragma: no branch", re.compile(r"(?i:#\s*pragma[:\s]?\s*no\s*branch)")),
)
PYRIGHT_SETTINGS = re.compile(r"#\s*pyright\s*:(?!\s*ignore)(?P<settings>[^#]*)")
PYRIGHT_RELAXATION = re.compile(
    r"basic|off|standard|\w+=(?:false|none|warning|information)"
)

SEMGREP_DIRECTIVES: tuple[tuple[str, re.Pattern[str]], ...] = (
    (
        f"{SEMGREP}grep",
        re.compile(rf"(?i:{SEMGREP}(?:grep)?)(?:\s*:\s*(?P<codes>{NAMES}))?"),
    ),
)

TEXT_DIRECTIVES: tuple[tuple[str, re.Pattern[str]], ...] = (
    *SEMGREP_DIRECTIVES,
    (
        "eslint-disable",
        re.compile(
            r"eslint-disable(?:-next-line|-line)?(?![\w-])"
            r"(?P<codes>(?:(?!--|\*/)[^\n])*)"
        ),
    ),
    (
        "eslint config",
        re.compile(r"/\*\s*eslint\s(?P<setting>.*?)\*/", re.DOTALL),
    ),
    ("@ts-ignore", re.compile(r"@ts-ignore\b")),
    ("@ts-expect-error", re.compile(r"@ts-expect-error\b")),
    ("@ts-nocheck", re.compile(r"@ts-nocheck\b")),
    (
        "noqa",
        re.compile(
            r"(?i:(?://|/\*|--|\#)\s*noqa(?!\w))"
            r"(?:\s*:\s*(?P<codes>[\w.=]+(?:\s*,\s*[\w.]+)*))?"
        ),
    ),
    ("sqlfluff config", re.compile(r"--\s*sqlfluff\s*:(?P<setting>[^\n]*)")),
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


def split_codes(match: re.Match[str]) -> list[str]:
    groups = match.groupdict()
    if "setting" in groups:
        return ["".join(groups["setting"].split())]
    codes: list[str] = []
    for code in re.split(r"[\s,]+", groups.get("codes") or ""):
        if JOINED_CODES.fullmatch(code):
            codes += re.findall(r"[A-Z]+[0-9]+", code)
        elif code:
            codes.append(code)
    return codes


def directives(
    text: str, table: tuple[tuple[str, re.Pattern[str]], ...]
) -> Iterator[tuple[str, str]]:
    for kind, pattern in table:
        for match in pattern.finditer(text):
            for code in split_codes(match) or [""]:
                yield kind, code


def pyright_relaxations(comment: str) -> Iterator[tuple[str, str]]:
    for match in PYRIGHT_SETTINGS.finditer(comment):
        for setting in match["settings"].split(","):
            compact = "".join(setting.split())
            if PYRIGHT_RELAXATION.fullmatch(compact):
                yield "pyright", compact


def scan_whole(
    text: str, name: str, table: tuple[tuple[str, re.Pattern[str]], ...]
) -> Iterator[Found]:
    for kind, pattern in table:
        for match in pattern.finditer(text):
            line = text.count("\n", 0, match.start()) + 1
            for code in split_codes(match) or [""]:
                yield Found(Key(name, kind, code), line)


def scan_python(path: Path, name: str) -> Iterator[Found]:
    text = read_source(path)
    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        if token.type != tokenize.COMMENT:
            continue
        for kind, code in (
            *directives(token.string, PYTHON_DIRECTIVES),
            *pyright_relaxations(token.string),
        ):
            yield Found(Key(name, kind, code), token.start[0])
    yield from scan_whole(text, name, SEMGREP_DIRECTIVES)


def scan_text(path: Path, name: str) -> Iterator[Found]:
    text = path.read_text(encoding="utf-8", errors="replace")
    yield from scan_whole(text, name, TEXT_DIRECTIVES)


def gitleaks_markers(path: Path, name: str) -> Iterator[str]:
    if path.is_symlink() or not path.is_file():
        return
    for line, content in enumerate(path.read_bytes().split(b"\n"), start=1):
        if GITLEAKS_MARKER in content:
            yield (
                f"{name}:{line}: {GITLEAKS_MARKER.decode()} is never allowed; "
                "remove the secret or the marker"
            )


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
    return sorted({name for name in names if name})


def scan(root: Path) -> tuple[dict[Key, list[int]], list[str]]:
    found: dict[Key, list[int]] = {}
    problems: list[str] = []
    for name in tracked_files(root):
        path = root / name
        problems.extend(gitleaks_markers(path, name))
        suffix = path.suffix
        if (
            name.startswith(EXCLUDED)
            or suffix not in PYTHON_SUFFIXES | TEXT_SUFFIXES
            or not path.is_file()
        ):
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
