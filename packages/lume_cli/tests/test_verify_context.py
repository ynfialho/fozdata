"""Tests for running ``lume`` commands in-process from ``lume verify``."""

import io
import logging
from collections.abc import Iterator
from typing import Any

import click
import pytest
from lume_cli.verify.context import Context
from lume_ingest.registry import Registry

LOGGED = "a warning from the command"
EXIT_CUSTOM = 3


def unused() -> Any:
    raise AssertionError


@click.group()
def cli() -> None:
    """Commands that end in every way a command can."""


@cli.command()
@click.pass_context
def custom_exit(ctx: click.Context) -> None:
    ctx.exit(EXIT_CUSTOM)


@cli.command()
def logs() -> None:
    logging.getLogger("lume_cli.tests").warning(LOGGED)


@cli.command()
def crash() -> None:
    click.echo("before the crash")
    msg = "boom"
    raise RuntimeError(msg)


@cli.command()
def interrupted() -> None:
    raise KeyboardInterrupt


@cli.command()
def aborted() -> None:
    raise click.Abort


@cli.command()
def exits() -> None:
    message = "a message"
    raise SystemExit(message)


def context() -> Context:
    return Context(cli, Registry(), unused, unused)


@pytest.fixture
def root_stream() -> Iterator[io.StringIO]:
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    root = logging.getLogger()
    root.addHandler(handler)
    yield stream
    root.removeHandler(handler)


def test_ctx_exit_code_is_the_exit_code() -> None:
    assert context().run(["custom-exit"]).exit_code == EXIT_CUSTOM


def test_logs_are_captured_and_handlers_restored(root_stream: io.StringIO) -> None:
    result = context().run(["logs"])
    assert result.exit_code == 0
    assert LOGGED in result.output
    assert root_stream.getvalue() == ""
    logging.getLogger("lume_cli.tests").warning("after")
    assert root_stream.getvalue() == "after\n"


def test_unexpected_errors_keep_the_output_and_exit_1() -> None:
    result = context().run(["crash"])
    assert result.exit_code == 1
    assert result.output.startswith("before the crash\n")
    assert "RuntimeError: boom" in result.output


def test_keyboard_interrupt_stops_the_caller() -> None:
    with pytest.raises(KeyboardInterrupt):
        context().run(["interrupted"])


def test_other_endings_have_exit_codes() -> None:
    aborted = context().run(["aborted"])
    assert (aborted.exit_code, aborted.output) == (1, "Aborted!\n")
    assert context().run(["exits"]).exit_code == 1
