"""Fail when a task card's Files field names paths that cannot be right.

The Files field of ``.claude/templates/task-card.md`` is a bullet list in the
format of ``file_entries.py``: ``- `path` [(new)] [(dbt tests)] [: note]``.

* Every entry must match a file of the ref. An entry marked
  ``(new)`` is the exception; its parent folder must be tracked or listed
  as ``(new)`` too. Files at the repository root need no parent.
* A folder ends in ``/``. A tracked folder written without it is an error.
* A Python test (``test_*.py``, ``*_test.py`` or ``conftest.py``, file or
  glob) must sit under the pytest ``testpaths`` of ``pyproject.toml``.
* A folder outside the testpaths with a ``tests`` or ``test`` segment must be
  marked ``(dbt tests)``.

The paths are matched against the files of ``--ref`` (default ``origin/main``),
read with ``git ls-tree``, so a stale local checkout cannot hide a file. Run
``git fetch origin`` first. ``--after CARD.md`` (repeatable) names the cards of
the blocking tasks: their ``(new)`` entries, folders included, count as
existing.

Usage:
    check_card.py [--root DIR] [--ref REF] [--after CARD.md ...] CARD.md
"""

import argparse
import difflib
import fnmatch
import shutil
import subprocess
import sys
import tomllib
from collections.abc import Sequence
from pathlib import Path

from file_entries import (
    EXPECTED_FORM,
    Entry,
    card_field,
    covers,
    is_folder,
    is_glob,
    parse_entries,
    static_folder,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
TEST_FILE_PATTERNS = ("test_*.py", "*_test.py", "conftest.py")
TEST_SEGMENTS = frozenset({"tests", "test"})
SUGGESTIONS = 3
GIT_MISSING = "git is required to read the files of the ref"
DEFAULT_REF = "origin/main"


def close_matches(path: str, tracked: Sequence[str]) -> list[str]:
    wanted = path.rstrip("/").rsplit("/", maxsplit=1)[-1]
    same_name = sorted(
        name for name in tracked if name.rsplit("/", maxsplit=1)[-1] == wanted
    )
    similar = difflib.get_close_matches(path, tracked, n=SUGGESTIONS, cutoff=0.6)
    return list(dict.fromkeys(same_name + similar))[:SUGGESTIONS]


def parent_folder(path: str) -> str:
    if is_glob(path):
        return static_folder(path)
    stripped = path.rstrip("/")
    head, _, _ = stripped.rpartition("/")
    return f"{head}/" if head else ""


def parent_is_known(
    entry: Entry, entries: Sequence[Entry], tracked: Sequence[str]
) -> bool:
    parent = parent_folder(entry.path)
    if not parent:
        return True
    if any(name.startswith(parent) for name in tracked):
        return True
    return any(
        other.is_new and is_folder(other.path) and parent.startswith(other.path)
        for other in entries
        if other is not entry
    )


def is_tracked_folder(path: str, tracked: Sequence[str]) -> bool:
    return not is_glob(path) and any(name.startswith(f"{path}/") for name in tracked)


def existence_error(
    entry: Entry, entries: Sequence[Entry], tracked: Sequence[str]
) -> str | None:
    path = entry.path
    if not is_folder(path) and is_tracked_folder(path, tracked):
        return f"{path}: a folder ends in `/`; write `{path}/`"
    if any(covers(path, name) for name in tracked):
        return None
    if entry.is_new:
        if parent_is_known(entry, entries, tracked):
            return None
        return (
            f"{path}: marked (new) but its parent folder `{parent_folder(path)}` "
            "is not tracked; list that folder as (new) too"
        )
    message = f"{path}: name a real path (git ls-files) or mark it (new)"
    matches = close_matches(path, tracked)
    if matches:
        message += "; close matches: " + ", ".join(matches)
    return message


def is_python_test(path: str) -> bool:
    if is_folder(path):
        return False
    name = path.rsplit("/", maxsplit=1)[-1]
    return any(fnmatch.fnmatchcase(name, pattern) for pattern in TEST_FILE_PATTERNS)


def has_test_segment(path: str) -> bool:
    return bool(TEST_SEGMENTS.intersection(path.rstrip("/").split("/")))


def in_testpaths(path: str, testpaths: Sequence[str]) -> bool:
    return any(path.startswith(f"{testpath}/") for testpath in testpaths)


def test_location_error(entry: Entry, testpaths: Sequence[str]) -> str | None:
    path = entry.path
    outside = not in_testpaths(path, testpaths)
    places = ", ".join(testpaths)
    if outside and is_python_test(path):
        return (
            f"{path}: a Python test must live under the pytest testpaths "
            f"({places}); pytest never collects it here"
        )
    if (
        outside
        and is_folder(path)
        and has_test_segment(path)
        and not entry.is_dbt_tests
    ):
        return (
            f"{path}: a tests folder outside the pytest testpaths ({places}) "
            "must be marked (dbt tests)"
        )
    return None


def validate(
    entries: Sequence[Entry],
    tracked: Sequence[str],
    testpaths: Sequence[str],
) -> list[str]:
    errors: list[str] = []
    for entry in entries:
        error = existence_error(entry, entries, tracked) or test_location_error(
            entry, testpaths
        )
        if error:
            errors.append(error)
    return errors


def created_by(card: str) -> list[str]:
    field = card_field(card, "files")
    if field is None:
        return []
    entries, _ = parse_entries(field[1])
    created: list[str] = []
    for entry in entries:
        if not entry.is_new or is_glob(entry.path):
            continue
        parts = entry.path.rstrip("/").split("/")
        created.extend("/".join(parts[:end]) + "/" for end in range(1, len(parts)))
        created.append(entry.path)
    return created


def check_card(
    card: str,
    tracked: Sequence[str],
    testpaths: Sequence[str],
    after: Sequence[str] = (),
) -> list[str]:
    field = card_field(card, "files")
    if field is None:
        return ["the card has no Files field"]
    inline, lines = field
    if inline:
        return [
            f"the Files field must be a bullet list, one path per bullet as "
            f"{EXPECTED_FORM}; found `{inline}` on the Files line"
        ]
    entries, errors = parse_entries(lines)
    if not entries and not errors:
        return ["the Files field has no bullets"]
    known = [*tracked, *(path for earlier in after for path in created_by(earlier))]
    return errors + validate(entries, known, testpaths)


def git_output(root: Path, *args: str) -> bytes:
    git = shutil.which("git")
    if git is None:
        raise SystemExit(GIT_MISSING)
    result = subprocess.run(  # noqa: S603
        [git, *args],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        detail = result.stderr.decode().strip()
        failure = f"git {' '.join(args)} failed: {detail}; run git fetch origin"
        raise SystemExit(failure)
    return result.stdout


def tracked_files(root: Path, ref: str) -> list[str]:
    output = git_output(root, "ls-tree", "-r", "--name-only", "-z", ref)
    return sorted(name for name in output.decode().split("\0") if name)


def read_testpaths(root: Path, ref: str) -> list[str]:
    text = git_output(root, "show", f"{ref}:pyproject.toml").decode()
    data = tomllib.loads(text)
    options = data.get("tool", {}).get("pytest", {}).get("ini_options", {})
    return [str(item).rstrip("/") for item in options.get("testpaths", [])]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Check the Files of a task card.")
    parser.add_argument("card", type=Path)
    parser.add_argument("--root", type=Path, default=REPO_ROOT)
    parser.add_argument("--ref", default=DEFAULT_REF)
    parser.add_argument("--after", type=Path, action="append", default=[])
    args = parser.parse_args(argv)
    card_path: Path = args.card
    root: Path = args.root
    ref: str = args.ref
    after: list[Path] = args.after
    errors = check_card(
        card_path.read_text(encoding="utf-8"),
        tracked_files(root, ref),
        read_testpaths(root, ref),
        [path.read_text(encoding="utf-8") for path in after],
    )
    for error in errors:
        sys.stderr.write(f"{card_path}: {error}\n")
    if errors:
        sys.stderr.write(f"{len(errors)} problem(s) found in the card's Files.\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
