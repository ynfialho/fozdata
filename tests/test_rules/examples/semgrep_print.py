"""Violates print-outside-lume-cli: only the CLI prints."""


def report(count: int) -> None:
    print(f"loaded {count} rows")  # expect
