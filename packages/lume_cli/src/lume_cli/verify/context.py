"""What executors share: the ``lume`` group, the registry and the stores."""

import io
import logging
import traceback
from collections.abc import Callable, Generator, Sequence
from contextlib import (
    AbstractContextManager,
    ExitStack,
    contextmanager,
    nullcontext,
    redirect_stderr,
    redirect_stdout,
)
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol, cast

import click
from lume_ingest.manifest import Lake
from lume_ingest.registry import Registry
from lume_ingest.runner import RunnerConfig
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


@contextmanager
def _logs_to(stream: io.StringIO) -> Generator[None]:
    handlers = [
        cast("logging.StreamHandler[Any]", handler)
        for handler in logging.getLogger().handlers
        if type(handler) is logging.StreamHandler
    ]
    previous = [handler.stream for handler in handlers]
    for handler in handlers:
        handler.setStream(stream)
    try:
        yield
    finally:
        for handler, old in zip(handlers, previous, strict=True):
            handler.setStream(old)


def _exit_code(error: click.exceptions.Exit | SystemExit) -> int:
    if isinstance(error, click.exceptions.Exit):
        return error.exit_code
    code = error.code
    if code is None:
        return 0
    return code if isinstance(code, int) else 1


@dataclass(frozen=True)
class ApiReply:
    """What an API call answered, and how long it took."""

    status: int
    body: bytes
    seconds: float


class ApiClient(Protocol):
    """Calls the API over HTTP semantics: a method, a path with its query."""

    def request(self, method: str, target: str) -> ApiReply:
        """Send the request and return the reply."""
        ...


ApiFactory = Callable[[], AbstractContextManager[ApiClient]]


class SharedApi:
    """Opens the API on first use and keeps it for every item until closed."""

    def __init__(self, factory: ApiFactory) -> None:
        self._factory = factory
        self._stack = ExitStack()
        self._client: ApiClient | None = None

    def __call__(self) -> AbstractContextManager[ApiClient]:
        """Return a context that yields the shared client without closing it."""
        if self._client is None:
            self._client = self._stack.enter_context(self._factory())
        return nullcontext(self._client)

    def close(self) -> None:
        """Close the API if any item opened it."""
        self._stack.close()


def no_api() -> AbstractContextManager[ApiClient]:
    """Fail: this context was built without an API to call."""
    msg = "this lume command group has no API to verify"
    raise click.UsageError(msg)


@dataclass(frozen=True)
class Context:
    """The ``lume`` group to run commands in, and where checks read from.

    ``runner_config`` is the one ``lume ingest`` runs with, so checks see the
    same clock.
    """

    cli: click.Group
    registry: Registry
    lake_factory: Callable[[], Lake]
    connection_factory: Callable[[], Connection[Any]]
    runner_config: RunnerConfig = field(default_factory=RunnerConfig)
    api: ApiFactory = no_api

    def run(self, argv: Sequence[str]) -> CommandResult:
        """Run ``lume <argv>`` in this process, capturing its output and logs.

        A KeyboardInterrupt stops the caller instead of failing the command.
        """
        buffer = io.StringIO()
        with redirect_stdout(buffer), redirect_stderr(buffer), _logs_to(buffer):
            code = self._invoke(list(argv), buffer)
        return CommandResult(" ".join(["lume", *argv]), code, buffer.getvalue())

    def _invoke(self, argv: list[str], buffer: io.StringIO) -> int:
        try:
            returned = self.cli.main(argv, prog_name="lume", standalone_mode=False)
        except click.ClickException as error:
            buffer.write(f"Error: {error.format_message()}\n")
            return error.exit_code
        except click.Abort as error:
            cause = error.__cause__ or error.__context__
            if isinstance(cause, KeyboardInterrupt):
                raise cause from None
            buffer.write("Aborted!\n")
            return 1
        except (click.exceptions.Exit, SystemExit) as error:
            return _exit_code(error)
        except Exception:
            buffer.write(traceback.format_exc())
            return 1
        is_code = isinstance(returned, int) and not isinstance(returned, bool)
        return returned if is_code else 0

    def run_all(self, commands: Sequence[Sequence[str]]) -> Outcome | None:
        """Run commands in order; return a failure at the first nonzero exit."""
        for argv in commands:
            result = self.run(argv)
            if result.exit_code != 0:
                reason = f"`{result.command}` exited {result.exit_code}"
                return failed(reason, output=result.tail())
        return None
