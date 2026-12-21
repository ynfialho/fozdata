"""The one format for listing files, shared by the card and PR body checks.

A list of files is a bullet list, one entry per bullet::

    - `path/to/file.py`
    - `path/to/new_file.py` (new): why it is needed
    - `transform/tests/` (dbt tests)

The first backticked token of a bullet is the path. Markers ``(new)`` and
``(dbt tests)`` may follow it, then an optional ``: note``. Backticks in the
note are never read as paths. Indented lines after a bullet continue its note.
A folder ends in ``/``. In a glob, ``*`` stays inside one folder and ``**``
crosses folders.
"""

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, replace

EXPECTED_FORM = "- `path` [(new)] [(dbt tests)] [: note]"
BULLET = re.compile(
    r"^(?P<indent>\s*)[-*]\s+`(?P<path>[^`\n]+)`"
    r"(?P<markers>(?:\s*\((?:new|dbt tests)\))*)"
    r"\s*(?::\s*(?P<note>.*))?$"
)
MARKER = re.compile(r"\((new|dbt tests)\)")
HEADING = re.compile(r"^#{1,6}\s+(.*?)\s*#*\s*$")
CARD_FIELD = re.compile(r"^[-*]\s+\*\*(?P<name>[^*:]+):?\*\*:?\s*(?P<rest>.*)$")
HTML_COMMENT = re.compile(r"<!--.*?(?:-->|\Z)", re.DOTALL)
WILDCARDS = "*?"


@dataclass(frozen=True)
class Entry:
    path: str
    is_new: bool
    is_dbt_tests: bool
    note: str


def indent_of(line: str) -> int:
    return len(line) - len(line.lstrip())


def strip_comments(text: str) -> str:
    return HTML_COMMENT.sub("", text)


def parse_entries(lines: Iterable[str]) -> tuple[list[Entry], list[str]]:
    entries: list[Entry] = []
    errors: list[str] = []
    base: int | None = None
    in_bullet = False
    visible = strip_comments("\n".join(lines)).splitlines()
    for line in visible:
        if not line.strip():
            continue
        if base is None:
            base = indent_of(line)
        match = BULLET.match(line)
        if match is not None and indent_of(line) == base:
            markers = MARKER.findall(match.group("markers"))
            entries.append(
                Entry(
                    path=match.group("path").strip(),
                    is_new="new" in markers,
                    is_dbt_tests="dbt tests" in markers,
                    note=(match.group("note") or "").strip(),
                )
            )
            in_bullet = True
            continue
        if in_bullet and indent_of(line) > base:
            if match is None:
                last = entries[-1]
                entries[-1] = replace(last, note=f"{last.note} {line.strip()}".strip())
                continue
            errors.append(
                f"`{line.strip()}` is a nested bullet; nested bullets are not "
                f"allowed, write one path per bullet at the same indent as "
                f"{EXPECTED_FORM}"
            )
            continue
        in_bullet = False
        errors.append(
            f"`{line.strip()}` is not a file bullet; write one path per bullet "
            f"as {EXPECTED_FORM}"
        )
    return entries, errors


def pr_section(body: str, title: str) -> list[str] | None:
    collected: list[str] | None = None
    in_fence = False
    for line in strip_comments(body).splitlines():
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


def card_field(card: str, name: str) -> tuple[str, list[str]] | None:
    lines = card.splitlines()
    for index, line in enumerate(lines):
        match = CARD_FIELD.match(line)
        if match is None or match.group("name").strip().lower() != name:
            continue
        body: list[str] = []
        for following in lines[index + 1 :]:
            if CARD_FIELD.match(following) or HEADING.match(following):
                break
            body.append(following)
        return match.group("rest").strip(), body
    return None


def is_glob(path: str) -> bool:
    return any(char in path for char in WILDCARDS)


def is_folder(path: str) -> bool:
    return path.endswith("/")


def glob_to_regex(pattern: str) -> re.Pattern[str]:
    out: list[str] = []
    index = 0
    while index < len(pattern):
        if pattern.startswith("**/", index):
            out.append("(?:.*/)?")
            index += 3
            continue
        if pattern.startswith("**", index):
            out.append(".*")
            index += 2
            continue
        char = pattern[index]
        if char == "*":
            out.append("[^/]*")
        elif char == "?":
            out.append("[^/]")
        else:
            out.append(re.escape(char))
        index += 1
    return re.compile("".join(out))


def covers(entry: str, path: str) -> bool:
    pattern = glob_to_regex(entry)
    if is_folder(entry):
        return pattern.match(path) is not None
    return pattern.fullmatch(path) is not None


def static_folder(path: str) -> str:
    parts: list[str] = []
    for part in path.split("/")[:-1]:
        if is_glob(part):
            break
        parts.append(part)
    return "".join(f"{part}/" for part in parts)


def any_covers(entries: Sequence[str], path: str) -> bool:
    return any(covers(entry, path) for entry in entries)
