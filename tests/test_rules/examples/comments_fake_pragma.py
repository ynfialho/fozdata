"""Violates check_no_comments: free text after a pragma prefix is a comment."""


def answer() -> int:
    return 42  # noqa because the linter is wrong
