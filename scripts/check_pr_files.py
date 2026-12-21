"""Fail when a PR changes files that its body does not list.

Compares the files changed against the base branch with two sections of the PR
body (``.claude/templates/pr-body.md``), both in the format of
``file_entries.py``:

* ``## Files``: ``- `path` [(new)] [(dbt tests)] [: note]``, one bullet per
  path. A folder ends in ``/`` and covers what is under it; a glob covers what
  it matches (``*`` stays inside a folder, ``**`` crosses folders).
* ``## Authorized additions``: the same bullets for files outside the card's
  Files. The note after ``:`` is the reason and is mandatory.

``uv.lock`` counts as covered when any ``pyproject.toml`` changed in the diff.

The PR body is untrusted text: it is read from a file or from the ``PR_BODY``
environment variable, never from a shell command line. The base branch comes
from ``BASE_REF`` (the PR's ``github.base_ref``), so a stacked PR is compared
with its own base.

Usage:
    check_pr_files.py [--base REF] [--changed FILE] [--body-file FILE]

Without ``--changed`` the changed files come from
``git diff --name-only --no-renames -z <base>...HEAD``. The base defaults to
``origin/$BASE_REF``, or ``origin/main`` when ``BASE_REF`` is unset. Without
``--body-file`` the body comes from ``PR_BODY``.
"""

import argparse
import os
import shutil
import subprocess
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

from file_entries import Entry, any_covers, parse_entries, pr_section

FILES_TITLE = "files"
ADDITIONS_TITLE = "authorized additions"
LOCK_FILE = "uv.lock"
PROJECT_FILE = "pyproject.toml"
DEFAULT_BASE = "origin/main"
GIT_MISSING = "git is required to list the changed files"


def section_entries(body: str, title: str) -> tuple[list[Entry] | None, list[str]]:
    lines = pr_section(body, title)
    if lines is None:
        return None, []
    entries, errors = parse_entries(lines)
    return entries, [f"{title}: {error}" for error in errors]


def find_problems(body: str, changed: Sequence[str]) -> list[str]:
    files, problems = section_entries(body, FILES_TITLE)
    if files is None:
        return ["the PR body has no Files section; list every changed file there"]
    additions, addition_problems = section_entries(body, ADDITIONS_TITLE)
    problems += addition_problems
    for entry in additions or []:
        if not entry.note:
            problems.append(
                f"authorized addition `{entry.path}` has no reason; write "
                f"- `{entry.path}`: <reason>"
            )
    allowed = [entry.path for entry in files + (additions or [])]
    project_changed = any(Path(name).name == PROJECT_FILE for name in changed)
    for path in changed:
        if any_covers(allowed, path):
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
        [git, "diff", "--name-only", "--no-renames", "-z", f"{base}...HEAD"],
        capture_output=True,
        check=True,
    )
    return [name for name in result.stdout.decode().split("\0") if name]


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


def default_base(environ: Mapping[str, str]) -> str:
    base_ref = environ.get("BASE_REF", "").strip()
    return f"origin/{base_ref}" if base_ref else DEFAULT_BASE


def main(
    argv: list[str] | None = None, environ: Mapping[str, str] | None = None
) -> int:
    env = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(description="Compare a PR diff with its body.")
    parser.add_argument("--base", default=default_base(env))
    parser.add_argument("--changed", type=Path)
    parser.add_argument("--body-file", type=Path)
    args = parser.parse_args(argv)
    changed_path: Path | None = args.changed
    body_file: Path | None = args.body_file
    base: str = args.base
    changed = read_changed(changed_path) if changed_path else changed_files(base)
    problems = find_problems(read_body(body_file, env), changed)
    for problem in problems:
        sys.stderr.write(problem + "\n")
    if problems:
        sys.stderr.write(f"{len(problems)} problem(s) found in the PR body.\n")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
