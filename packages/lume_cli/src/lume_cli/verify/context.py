"""What executors share: the ``lume`` group, the registry and the stores."""

import io
from collections.abc import Callable, Sequence
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import dataclass
from typing import Any, Literal

import click
from lume_ingest.manifest import Lake
from lume_ingest.registry import Registry
from psycopg import Connection

Status = Literal["pass", "fail", "skip"]
PASSED: Status = "pass"
FAILED: Status = "fail"
SKIPPED: Status = "skip"
OUTPUT_TAIL_LINES = 20


@dataclass(frozen=True)
class CommandResult:
    """The exit code and captured output of one in-process ``lume`` command."""

    command: str
    exit_code: int
    output: str

    def tail(self, lines: int = OUTPUT_TAIL_LINES) -> str:
        """Return the last lines of the output."""
        return "\n".join(self.output.strip().splitlines()[-lines:])


@dataclass(frozen=True)
class Outcome:
    """The result of one item: its status, why, and any command output."""

    status: Status
    reasons: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    output: str = ""


def failed(*reasons: str, output: str = "") -> Outcome:
    """Return a failed outcome."""
    return Outcome(FAILED, tuple(reasons), output=output)


def skipped(warning: str) -> Outcome:
    """Return a skipped outcome with a warning."""
    return Outcome(SKIPPED, warnings=(warning,))


def _exit_code(code: object) -> int:
    if code is None:
        return 0
    return code if isinstance(code, int) else 1


@dataclass(frozen=True)
class Context:
    """The ``lume`` group to run commands in, and where checks read from."""

    cli: click.Group
    registry: Registry
    lake_factory: Callable[[], Lake]
    connection_factory: Callable[[], Connection[Any]]

    def run(self, argv: Sequence[str]) -> CommandResult:
        """Run ``lume <argv>`` in this process, capturing its output."""
        buffer = io.StringIO()
        code = 0
        with redirect_stdout(buffer), redirect_stderr(buffer):
            try:
                self.cli.main(list(argv), prog_name="lume", standalone_mode=False)
            except click.ClickException as error:
                buffer.write(f"Error: {error.format_message()}\n")
                code = error.exit_code
            except click.exceptions.Exit as error:
                code = error.exit_code
            except click.Abort:
                code = 1
            except SystemExit as error:
                code = _exit_code(error.code)
        return CommandResult(" ".join(["lume", *argv]), code, buffer.getvalue())

    def run_all(self, commands: Sequence[Sequence[str]]) -> Outcome | None:
        """Run commands in order; return a failure at the first nonzero exit."""
        for argv in commands:
            result = self.run(argv)
            if result.exit_code != 0:
                reason = f"`{result.command}` exited {result.exit_code}"
                return failed(reason, output=result.tail())
        return None
