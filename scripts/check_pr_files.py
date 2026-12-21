"""Fail when a PR changes files that its body does not list.

Compares the files changed against the base branch with two sections of the PR
body (``.claude/templates/pr-body.md``):

* ``## Files``: one bullet per path, the path in backticks. An entry may be a
  folder ending in ``/`` or a glob and covers what is under it.
* ``## Authorized additions``: one bullet per extra path, written
  ``- `path`: reason``. A bullet without a reason fails.

``uv.lock`` counts as covered when any ``pyproject.toml`` changed in the diff.

The PR body is untrusted text: it is read from a file or from the ``PR_BODY``
environment variable, never from a shell command line.

Usage:
    check_pr_files.py [--base REF] [--changed FILE] [--body-file FILE]

Without ``--changed`` the changed files come from
``git diff --name-only <base>...HEAD`` (base defaults to ``origin/main``).
Without ``--body-file`` the body comes from ``PR_BODY``.
"""

import argparse
import os
import re
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

HEADING = re.compile(r"^#{1,6}\s+(.*?)\s*#*\s*$")
BULLET = re.compile(r"^\s*[-*+]\s+(.*)$")
BACKTICKED = re.compile(r"^`([^`\n]+)`(.*)$")
FILES_TITLE = "files"
ADDITIONS_TITLE = "authorized additions"
LOCK_FILE = "uv.lock"
PROJECT_FILE = "pyproject.toml"
GIT_MISSING = "git is required to list the changed files"


def section_lines(body: str, title: str) -> list[str] | None:
    lines = body.splitlines()
    collected: list[str] | None = None
    in_fence = False
    for line in lines:
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
        heading = None if in_fence else HEADING.match(line)
        if heading is not None:
            if collected is not None:
                break
            if heading.group(1).strip().lower() == title:
                collected = []
            continue
        if collected is not None:
            collected.append(line)
    return collected


def bullet_entries(lines: Sequence[str]) -> list[tuple[str, str]]:
    entries: list[tuple[str, str]] = []
    for line in lines:
        bullet = BULLET.match(line)
        if bullet is None:
            continue
        item = BACKTICKED.match(bullet.group(1).strip())
        if item is None:
            continue
        entries.append((item.group(1).strip(), item.group(2).strip()))
    return entries


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    out: list[str] = []
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if pattern.startswith("**/", index):
            out.append("(?:.*/)?")
            index += 3
            continue
        if pattern.startswith("**", index):
            out.append(".*")
            index += 2
            continue
        if char == "*":
            out.append("[^/]*")
        elif char == "?":
            out.append("[^/]")
        else:
            out.append(re.escape(char))
        index += 1
    return re.compile("".join(out))


def covers(entry: str, path: str) -> bool:
    if any(char in entry for char in "*?"):
        return glob_to_regex(entry).fullmatch(path) is not None
    if entry.endswith("/"):
        return path.startswith(entry)
    return path == entry


def reason_of(rest: str) -> str:
    if not rest.startswith(":"):
        return ""
    return rest[1:].strip()


def find_problems(body: str, changed: Sequence[str]) -> list[str]:
    files_lines = section_lines(body, FILES_TITLE)
    if files_lines is None:
        return ["the PR body has no Files section; list every changed file there"]
    listed = [path for path, _ in bullet_entries(files_lines)]
    problems: list[str] = []
    additions: list[str] = []
    addition_lines = section_lines(body, ADDITIONS_TITLE) or []
    for path, rest in bullet_entries(addition_lines):
        if reason_of(rest):
            additions.append(path)
        else:
            problems.append(
                f"authorized addition `{path}` has no reason; write "
                f"`- `{path}`: <reason>`"
            )
    allowed = listed + additions
    project_changed = any(Path(name).name == PROJECT_FILE for name in changed)
    for path in changed:
        if any(covers(entry, path) for entry in allowed):
            continue
        if path == LOCK_FILE and project_changed:
            continue
        problems.append(
            f"`{path}` changed but is not in Files; list it under "
            "Authorized additions with a reason"
        )
    return problems


def changed_files(base: str) -> list[str]:
    git = shutil.which("git")
    if git is None:
        raise SystemExit(GIT_MISSING)
    result = subprocess.run(  # noqa: S603
        [git, "diff", "--name-only", f"{base}...HEAD"],
        capture_output=True,
        text=True,
        check=True,
    )
    return [line for line in result.stdout.splitlines() if line]


def read_changed(path: Path) -> list[str]:
    return [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


def read_body(body_file: Path | None, environ: Mapping[str, str]) -> str:
    if body_file is not None:
        return body_file.read_text(encoding="utf-8")
    return environ.get("PR_BODY", "")


def main(
    argv: list[str] | None = None, environ: Mapping[str, str] | None = None
) -> int:
    parser = argparse.ArgumentParser(description="Compare a PR diff with its body.")
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--changed", type=Path)
    parser.add_argument("--body-file", type=Path)
    args = parser.parse_args(argv)
    changed_path: Path | None = args.changed
    body_file: Path | None = args.body_file
    base: str = args.base
    changed = read_changed(changed_path) if changed_path else changed_files(base)
    body = read_body(body_file, os.environ if environ is None else environ)
    problems = find_problems(body, changed)
    for problem in problems:
        sys.stderr.write(problem + "\n")
    if problems:
        sys.stderr.write(f"{len(problems)} problem(s) found in the PR body.\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
