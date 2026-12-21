#!/usr/bin/env python3
import json
import os
import re
import sys

MESSAGE = (
    "A pipe hides the exit code; run `scripts/check.sh > log 2>&1; echo exit=$?`"
    " then read the log"
)
EXIT_BLOCKED = 2
OPEN = "\x01"
CLOSE = "\x02"
PIPE = "\x03"
SEP = "\x04"
QUOTED = "QUOTED"
OPERATORS = {
    "||": SEP,
    "&&": SEP,
    "|&": PIPE,
    "|": PIPE,
    ";": SEP,
    "\n": SEP,
    "$(": OPEN,
    "(": OPEN,
    ")": CLOSE,
    "`": "`",
}
OPERATOR_CHARS = "|&;\n()`{}$"
COMMENT_START = " \t\n;&|()"
STANDALONE_BOUNDARY = " \t\n;|&()"
ALLOWED_TOOLS = frozenset(
    {
        "grep",
        "rg",
        "cat",
        "sed",
        "awk",
        "echo",
        "printf",
        "ls",
        "find",
        "ps",
        "pgrep",
        "git",
        "gh",
        "tail",
        "head",
        "wc",
        "less",
        "bat",
    }
)
SKIPPED_PREFIXES = frozenset(
    {"!", "time", "do", "then", "if", "else", "elif", "while", "`"}
)
ASSIGNMENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")
HEREDOC = re.compile(r'(?<![<\w])<<(-?)[ \t]*([\'"]?)([A-Za-z_]\w*)\2')


def strip_heredocs(text):
    kept = []
    pending = []
    for line in text.split("\n"):
        if pending:
            strip_tabs, delimiter = pending[0]
            candidate = line.lstrip("\t") if strip_tabs else line
            if candidate == delimiter:
                pending.pop(0)
            continue
        kept.append(line)
        pending.extend(
            (match.group(1) == "-", match.group(3)) for match in HEREDOC.finditer(line)
        )
    return "\n".join(kept)


def is_standalone(text, index):
    before = text[index - 1] if index > 0 else " "
    after = text[index + 1] if index + 1 < len(text) else " "
    return before in STANDALONE_BOUNDARY and after in STANDALONE_BOUNDARY


def scan_ampersand(text, index):
    if text[index - 1 : index] == ">" or text[index + 1 : index + 2] == ">":
        return "&", index + 1
    return f" {SEP} ", index + 1


def scan_operator(text, index):
    for width in (2, 1):
        token = OPERATORS.get(text[index : index + width])
        if token is not None:
            return f" {token} ", index + width
    char = text[index]
    if char == "&":
        return scan_ampersand(text, index)
    if char in "{}" and is_standalone(text, index):
        token = OPEN if char == "{" else CLOSE
        return f" {token} ", index + 1
    return char, index + 1


def scan_quote(text, index):
    quote = text[index]
    end = index + 1
    while end < len(text) and text[end] != quote:
        end += 2 if quote == '"' and text[end] == "\\" else 1
    inner = text[index + 1 : end]
    if quote == "'" or ("$(" not in inner and "`" not in inner):
        return f" {QUOTED} ", end + 1
    return f" {scan(inner)} ", end + 1


def scan_step(text, index):
    char = text[index]
    if char in "'\"":
        return scan_quote(text, index)
    if char == "\\":
        return f" {QUOTED} ", index + 2
    if char == "#" and (index == 0 or text[index - 1] in COMMENT_START):
        end = text.find("\n", index)
        return "", (len(text) if end == -1 else end)
    if char in OPERATOR_CHARS:
        return scan_operator(text, index)
    return char, index + 1


def scan(text):
    pieces = []
    index = 0
    while index < len(text):
        piece, index = scan_step(text, index)
        pieces.append(piece)
    return "".join(pieces)


def tokenize(command):
    text = re.sub(r"\\\n", "", command)
    return scan(strip_heredocs(text)).split()


def first_real_word(words):
    for word in words:
        if word in SKIPPED_PREFIXES or ASSIGNMENT.match(word):
            continue
        return os.path.basename(word)
    return ""


def is_check_word(word):
    return word.endswith("check.sh") or os.path.basename(word) == "pytest"


def is_target(words, group_hit):
    if group_hit:
        return True
    if first_real_word(words) in ALLOWED_TOOLS:
        return False
    return any(is_check_word(word) for word in words)


def stage_done(frames, words, group_hit):
    if frames and is_target(words, group_hit):
        frames[-1][2] = True


def close_group(frames, words, group_hit):
    if not frames:
        return [], False
    stage_done(frames, words, group_hit)
    saved_words, saved_hit, inner_hit = frames.pop()
    return saved_words, saved_hit or inner_hit


def pipes_into_target(tokens):
    frames = []
    words = []
    group_hit = False
    for token in tokens:
        if token == PIPE:
            if is_target(words, group_hit):
                return True
            words, group_hit = [], False
        elif token == OPEN:
            frames.append([words, group_hit, False])
            words, group_hit = [], False
        elif token == CLOSE:
            words, group_hit = close_group(frames, words, group_hit)
        elif token == SEP:
            stage_done(frames, words, group_hit)
            words, group_hit = [], False
        else:
            words.append(token)
    return False


def read_command():
    command = json.load(sys.stdin)["tool_input"]["command"]
    if not isinstance(command, str):
        return ""
    return command


def main():
    try:
        blocked = pipes_into_target(tokenize(read_command()))
    except Exception:
        blocked = False
    if blocked:
        sys.stderr.write(MESSAGE + "\n")
        return EXIT_BLOCKED
    return 0


if __name__ == "__main__":
    sys.exit(main())
