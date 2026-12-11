"""Fail on ``#`` comments in Python files outside ``tests/``.

Code explains itself through names, types and docstrings. Allowed comments
are pragmas only: ``# noqa``, ``# noqa: CODES`` and ``# type: ignore`` (with
optional ``[rules]``), possibly chained, plus a shebang on the first line.

Usage:
    check_no_comments.py [--root DIR] [FILE ...]

Without files, every ``.py`` file under ``--root`` (default: the repository
root) is scanned, skipping any directory named ``tests`` and tooling
directories. Files given explicitly are always checked.
"""

import argparse
import io
import os
import re
import shutil
import subprocess
import sys
import tokenize
from collections.abc import Iterable, Iterator
from pathlib import Path

PRAGMA = re.compile(
    r"#\s*noqa(?::\s*[A-Z]+[0-9]+(?:\s*,\s*[A-Z]+[0-9]+)*)?"
    r"|#\s*type:\s*ignore(?:\[[\w-]+(?:\s*,\s*[\w-]+)*\])?"
)
PRAGMA_SEPARATOR = re.compile(r"\s+(?=#)")
SKIPPED_DIRS = frozenset(
    {
        ".git",
        ".venv",
        "venv",
        "__pycache__",
        "node_modules",
        "tests",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
    }
)
REPO_ROOT = Path(__file__).resolve().parent.parent


def is_allowed(comment: str, line: int) -> bool:
    """Return whether a comment token is one of the permitted forms."""
    if line == 1 and comment.startswith("#!"):
        return True
    parts = PRAGMA_SEPARATOR.split(comment.strip())
    return all(PRAGMA.fullmatch(part) for part in parts)


def read_source(path: Path) -> str:
    """Decode a Python file strictly, honouring its encoding declaration.

    tokenize replaces undecodable bytes silently, so decoding happens here.
    """
    data = path.read_bytes()
    encoding, _ = tokenize.detect_encoding(io.BytesIO(data).readline)
    return data.decode(encoding)


def find_comments(path: Path) -> Iterator[tuple[int, str]]:
    """Yield (line, text) for every disallowed comment in a Python file."""
    source = io.StringIO(read_source(path))
    for token in tokenize.generate_tokens(source.readline):
        if token.type != tokenize.COMMENT:
            continue
        line = token.start[0]
        if not is_allowed(token.string, line):
            yield line, token.string


def git_python_files(root: Path) -> list[Path] | None:
    """Return tracked and untracked, non-ignored .py files, or None without git."""
    git = shutil.which("git")
    if git is None:
        return None
    result = subprocess.run(  # noqa: S603
        [git, "ls-files", "-z", "--cached", "--others", "--exclude-standard", "*.py"],
        cwd=root,
        capture_output=True,
        check=False,
    )
    if result.returncode != 0:
        return None
    names = result.stdout.decode().split("\0")
    return [root / name for name in sorted(set(names)) if name]


def discover(root: Path) -> Iterator[Path]:
    """Yield Python files under root, skipping tests and tooling dirs.

    Inside a git work tree the file list honours .gitignore; elsewhere the
    directory tree is walked.
    """
    tracked = git_python_files(root)
    if tracked is not None:
        for path in tracked:
            relative_parts = path.relative_to(root).parts[:-1]
            if SKIPPED_DIRS.isdisjoint(relative_parts) and path.is_file():
                yield path
        return
    for directory, subdirs, filenames in os.walk(root):
        subdirs[:] = sorted(d for d in subdirs if d not in SKIPPED_DIRS)
        for filename in sorted(filenames):
            if filename.endswith(".py"):
                yield Path(directory) / filename


def check(paths: Iterable[Path]) -> list[str]:
    """Return one error line per disallowed comment found in paths."""
    errors: list[str] = []
    for path in paths:
        try:
            found = list(find_comments(path))
        except UnicodeDecodeError as error:
            line = error.object[: error.start].count(b"\n") + 1
            errors.append(f"{path}:{line}: cannot decode: {error.reason}")
            continue
        except (SyntaxError, tokenize.TokenError) as error:
            errors.append(f"{path}: cannot tokenize: {error}")
            continue
        errors.extend(
            f"{path}:{line}: comment not allowed: {text}" for line, text in found
        )
    return errors


def main(argv: list[str] | None = None) -> int:
    """Run the check and return the process exit code."""
    parser = argparse.ArgumentParser(description="Fail on # comments outside tests/.")
    parser.add_argument("--root", type=Path, default=REPO_ROOT)
    parser.add_argument("files", nargs="*", type=Path)
    args = parser.parse_args(argv)
    root: Path = args.root
    files: list[Path] = args.files
    errors = check(files or discover(root))
    for error in errors:
        sys.stderr.write(error + "\n")
    if errors:
        sys.stderr.write(
            f"{len(errors)} problem(s) found. Express intent with names, types or "
            "docstrings instead.\n"
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
