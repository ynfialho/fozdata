"""Fail when a task card's Files section names paths that cannot be right.

Reads a task card in the ``.claude/templates/task-card.md`` format. The Files
entry may be one comma-separated line or a bullet list; paths are written in
backticks. An entry may be a file, a folder ending in ``/`` or a glob, and may
be followed by ``(new)`` when the task creates it.

Two problems fail the card:

* an entry that does not exist in ``git ls-files`` and whose parent folder does
  not exist either, unless it is marked ``(new)``;
* a Python test path outside the pytest ``testpaths`` of ``pyproject.toml``.
  Python test paths are ``test_*.py``, ``*_test.py`` and ``conftest.py`` files
  and globs, and a ``tests/`` folder that the card calls the place for pytest
  or Python tests or that already holds tracked ``.py`` files. A ``tests/``
  folder of dbt tests (``.sql``, ``.yml``, fixtures) is accepted anywhere.

Usage:
    check_card.py [--root DIR] CARD.md
"""

import argparse
import difflib
import fnmatch
import re
import shutil
import subprocess
import sys
import tomllib
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

REPO_ROOT = Path(__file__).resolve().parent.parent
FILES_FIELD = re.compile(r"^[-*]?\s*\*\*Files:?\*\*:?\s*(.*)$")
NEXT_FIELD = re.compile(r"^[-*]?\s*\*\*[^*]+\*\*|^#")
BACKTICKED = re.compile(r"`([^`\n]+)`")
NEW_MARKER = re.compile(r"^\s*\(\s*new\b", re.IGNORECASE)
PATH_WORD = re.compile(
    r"^[\w.*?\[\]{}-]+(?:\.(?:py|sql|ya?ml|md|toml|lock|json|sh|csv|ndjson|ts|tsx"
    r"|js|cfg|ini|txt|env))$"
)
TEST_FILE = re.compile(r"^(?:test_.*|.*_test|conftest)\.py$")
TEST_DIRS = frozenset({"tests", "test"})
PYTHON_TEST_HINT = re.compile(r"\bpytest\b|\bpython\b|\.py\b", re.IGNORECASE)
CLAUSE_SPLIT = re.compile(r"[;,\n]")
SUGGESTIONS = 3
GIT_MISSING = "git is required to read git ls-files"


@dataclass(frozen=True)
class Entry:
    path: str
    is_new: bool
    clause: str


def files_section(card: str) -> str | None:
    lines = card.splitlines()
    for index, line in enumerate(lines):
        match = FILES_FIELD.match(line.strip())
        if match is None:
            continue
        body = [match.group(1)]
        for following in lines[index + 1 :]:
            if NEXT_FIELD.match(following.strip()):
                break
            body.append(following)
        return "\n".join(body)
    return None


def looks_like_path(token: str) -> bool:
    if " " in token or token.startswith(("http:", "https:")):
        return False
    return "/" in token or PATH_WORD.fullmatch(token) is not None


def clause_around(text: str, start: int, end: int) -> str:
    left = max(
        (m.end() for m in CLAUSE_SPLIT.finditer(text, 0, start)),
        default=0,
    )
    right = next(
        (m.start() for m in CLAUSE_SPLIT.finditer(text, end)),
        len(text),
    )
    return text[left:right]


def parse_entries(section: str) -> list[Entry]:
    entries: list[Entry] = []
    for match in BACKTICKED.finditer(section):
        token = match.group(1).strip()
        if not looks_like_path(token):
            continue
        entries.append(
            Entry(
                path=token,
                is_new=NEW_MARKER.match(section[match.end() :]) is not None,
                clause=clause_around(section, match.start(), match.end()),
            )
        )
    if entries:
        return entries
    for raw in re.split(r"[,\n]", section):
        word = raw.strip().lstrip("-* ").split(" ")[0].strip(".:")
        if word and looks_like_path(word):
            entries.append(
                Entry(
                    path=word,
                    is_new="(new" in raw.lower(),
                    clause=raw,
                )
            )
    return entries


def is_glob(path: str) -> bool:
    return any(char in path for char in "*?[")


def is_folder(path: str) -> bool:
    return path.endswith("/")


def under(path: str, folder: str) -> bool:
    return path == folder or path.startswith(folder.rstrip("/") + "/")


def static_prefix(path: str) -> str:
    parts: list[str] = []
    for part in PurePosixPath(path).parts:
        if is_glob(part):
            break
        parts.append(part)
    return "/".join(parts)


def exists(path: str, tracked: Sequence[str]) -> bool:
    if is_glob(path):
        return any(fnmatch.fnmatchcase(name, path) for name in tracked)
    if is_folder(path):
        return any(under(name, path) for name in tracked)
    return path in tracked or any(under(name, path) for name in tracked)


def parent_exists(path: str, tracked: Sequence[str]) -> bool:
    if is_glob(path):
        folder = static_prefix(path)
    else:
        folder = str(PurePosixPath(path.rstrip("/")).parent)
    if folder in {"", "."}:
        return True
    return any(under(name, folder) for name in tracked)


def close_matches(path: str, tracked: Sequence[str]) -> list[str]:
    wanted = PurePosixPath(path.rstrip("/")).name
    same_name = sorted(
        name for name in tracked if PurePosixPath(name).name == wanted and wanted
    )
    similar = difflib.get_close_matches(path, tracked, n=SUGGESTIONS, cutoff=0.6)
    found = list(dict.fromkeys(same_name + similar))
    return found[:SUGGESTIONS]


def is_test_directory(path: str) -> bool:
    last = PurePosixPath(path.rstrip("/")).name
    return last in TEST_DIRS


def is_python_test(entry: Entry, tracked: Sequence[str]) -> bool:
    path = entry.path
    name = PurePosixPath(path.rstrip("/")).name
    if not is_folder(path) and name.endswith(".py"):
        if is_glob(name):
            parents = PurePosixPath(path).parent.parts
            return name.startswith("test_") or bool(TEST_DIRS.intersection(parents))
        return TEST_FILE.fullmatch(name) is not None
    if is_folder(path) and is_test_directory(path):
        if PYTHON_TEST_HINT.search(entry.clause):
            return True
        return any(under(n, path) and n.endswith(".py") for n in tracked)
    return False


def in_testpaths(path: str, testpaths: Iterable[str]) -> bool:
    return any(under(path, testpath) for testpath in testpaths)


def validate(
    entries: Sequence[Entry],
    tracked: Sequence[str],
    testpaths: Sequence[str],
) -> list[str]:
    errors: list[str] = []
    for entry in entries:
        path = entry.path
        missing = (
            not entry.is_new
            and not exists(path, tracked)
            and not parent_exists(path, tracked)
        )
        if missing:
            message = f"{path}: name a real path (git ls-files)"
            matches = close_matches(path, tracked)
            if matches:
                message += "; close matches: " + ", ".join(matches)
            errors.append(message)
            continue
        if is_python_test(entry, tracked) and not in_testpaths(path, testpaths):
            errors.append(
                f"{path}: Python tests must live under the pytest testpaths "
                f"({', '.join(testpaths)}); pytest never collects this path"
            )
    return errors


def tracked_files(root: Path) -> list[str]:
    git = shutil.which("git")
    if git is None:
        raise SystemExit(GIT_MISSING)
    result = subprocess.run(  # noqa: S603
        [git, "ls-files", "-z"],
        cwd=root,
        capture_output=True,
        check=True,
    )
    return sorted(name for name in result.stdout.decode().split("\0") if name)


def read_testpaths(root: Path) -> list[str]:
    data = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    options = data.get("tool", {}).get("pytest", {}).get("ini_options", {})
    return [str(item).rstrip("/") for item in options.get("testpaths", [])]


def check_card(
    card: str,
    tracked: Sequence[str],
    testpaths: Sequence[str],
) -> list[str]:
    section = files_section(card)
    if section is None:
        return ["the card has no Files field"]
    entries = parse_entries(section)
    if not entries:
        return ["the Files field names no path; list every file or folder in backticks"]
    return validate(entries, tracked, testpaths)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check the Files of a task card.")
    parser.add_argument("card", type=Path)
    parser.add_argument("--root", type=Path, default=REPO_ROOT)
    args = parser.parse_args(argv)
    card_path: Path = args.card
    root: Path = args.root
    errors = check_card(
        card_path.read_text(encoding="utf-8"),
        tracked_files(root),
        read_testpaths(root),
    )
    for error in errors:
        sys.stderr.write(f"{card_path}: {error}\n")
    if errors:
        sys.stderr.write(f"{len(errors)} problem(s) found in the card's Files.\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
