#!/usr/bin/env python3
import json
import os
import re
import shlex
import sys

MESSAGE = (
    "A pipe hides the exit code; run `scripts/check.sh > log 2>&1; echo exit=$?`"
    " then read the log"
)
PIPES = frozenset({"|", "|&"})
SEPARATORS = PIPES | {"||", "&&", ";", ";;", "&", "(", ")"}
TARGETS = frozenset({"pytest", "check.sh"})
PREFIX_WORDS = frozenset({"{", "time", "env", "nohup", "exec"})
ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
EXIT_BLOCKED = 2


def is_prefix(word):
    return word in PREFIX_WORDS or ASSIGNMENT.match(word) is not None


def program(words):
    index = 0
    while index < len(words) and is_prefix(words[index]):
        index += 1
    words = words[index:]
    if words and os.path.basename(words[0]) == "uv" and words[1:2] == ["run"]:
        words = words[2:]
        while words and words[0].startswith("-"):
            words = words[1:]
    if (
        words
        and os.path.basename(words[0]).startswith("python")
        and words[1:2] == ["-m"]
    ):
        words = words[2:]
    return os.path.basename(words[0]) if words else ""


def pipes_target(command):
    lexer = shlex.shlex(
        command.replace("\n", " ; "), posix=True, punctuation_chars=True
    )
    lexer.whitespace_split = True
    lexer.commenters = ""
    segment = []
    for token in lexer:
        if token not in SEPARATORS:
            segment.append(token)
            continue
        if token in PIPES and program(segment) in TARGETS:
            return True
        segment = []
    return False


def main():
    try:
        command = json.load(sys.stdin)["tool_input"]["command"]
    except (ValueError, KeyError, TypeError):
        return 0
    if not isinstance(command, str):
        return 0
    try:
        blocked = pipes_target(command)
    except ValueError:
        return 0
    if blocked:
        sys.stderr.write(MESSAGE + "\n")
        return EXIT_BLOCKED
    return 0


if __name__ == "__main__":
    sys.exit(main())
