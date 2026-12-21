"""The error boundary: expected failures are one line and exit 1, never a traceback."""

import os
import socket
import subprocess
import sys
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

import click
import pytest
from botocore.exceptions import (
    ClientError,
    ConnectTimeoutError,
    EndpointConnectionError,
    NoCredentialsError,
    PartialCredentialsError,
    ReadTimeoutError,
)
from click.testing import CliRunner
from foz_api.settings import ApiSettings
from foz_cli.main import FozGroup, build_cli, describe_failure
from foz_common.errors import ConfigurationError, FozError
from foz_common.settings import Settings
from foz_lake.duckdb import LakeConnectionError
from psycopg import OperationalError
from pydantic import BaseModel, ValidationError

CANARY_DB = "hunter2-database-password"
CANARY = "hunter2-secret"
EXIT_FAILED = 1
EXIT_USAGE = 2
EXIT_CUSTOM = 3
STARTUP_ERROR = "Error: invalid settings: FOZ_LAKE_DUCKDB_THREADS"


@dataclass(frozen=True)
class Outcome:
    args: tuple[str, ...] = ()
    exit_code: int = EXIT_FAILED
    message: str = ""


NO_LAKE = "FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
NO_POSTGRES = "cannot connect to Postgres:"
OUTCOMES = {
    "bench": Outcome(message="cannot connect:"),
    "export-worker": Outcome(("--once",), message="cannot connect:"),
    "history": Outcome(("awards",), message=f"cannot open the lake: {NO_LAKE}"),
    "ingest": Outcome(("pncp", "awards", "--since", "2024-01-01"), message=NO_LAKE),
    "keys create": Outcome(
        ("--account", "acme", "--plan", "free"), message="cannot create the key:"
    ),
    "lake gc": Outcome(message=NO_LAKE),
    "load": Outcome(("pncp", "awards", "--since", "2024-01-01"), message=NO_POSTGRES),
    "prune": Outcome(("awards",), message=NO_LAKE),
    "publish": Outcome(("awards",), message=NO_POSTGRES),
    "snapshot": Outcome(("awards", "--full"), message=NO_LAKE),
    "transform": Outcome(exit_code=EXIT_USAGE, message="no transform/dbt_project.yml"),
    "verify": Outcome(exit_code=EXIT_USAGE, message="no features/ folder"),
}


def leaf_commands(group: click.Group, prefix: tuple[str, ...] = ()) -> list[str]:
    paths: list[str] = []
    for name, command in sorted(group.commands.items()):
        path = (*prefix, name)
        if isinstance(command, click.Group):
            paths.extend(leaf_commands(command, path))
        else:
            paths.append(" ".join(path))
    return paths


COMMANDS = leaf_commands(build_cli())


def closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


@pytest.fixture
def without_lake(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> Iterator[dict[str, str]]:
    for name in [name for name in os.environ if name.startswith("FOZ_")]:
        monkeypatch.delenv(name)
    monkeypatch.setenv(
        "FOZ_DATABASE_URL",
        f"postgresql://foz:{CANARY_DB}@127.0.0.1:{closed_port()}/foz",
    )
    monkeypatch.setenv("FOZ_VALKEY_URL", f"redis://127.0.0.1:{closed_port()}/0")
    monkeypatch.chdir(tmp_path)
    yield {key: value for key, value in os.environ.items() if key.startswith("FOZ_")}


def test_every_expectation_names_a_registered_command() -> None:
    assert set(OUTCOMES) <= set(COMMANDS)


@pytest.mark.parametrize("command", COMMANDS)
def test_a_command_without_lake_settings_reports_one_line_and_no_traceback(
    command: str, without_lake: dict[str, str]
) -> None:
    outcome = OUTCOMES.get(command, Outcome())
    result = CliRunner().invoke(build_cli(), [*command.split(), *outcome.args])
    assert result.exit_code == outcome.exit_code, result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert "Traceback" not in result.output
    assert "Error: " in result.output
    assert outcome.message in result.output
    assert CANARY_DB not in result.output
    assert CANARY not in result.output


def foz_script(
    tmp_path: Path, *args: str, **extra: str
) -> subprocess.CompletedProcess[str]:
    env = {key: value for key, value in os.environ.items() if key != "PYTHONPATH"}
    for name in [name for name in env if name.startswith("FOZ_")]:
        del env[name]
    env.update(extra)
    return subprocess.run(
        [sys.executable, "-c", "from foz_cli.main import main; main()", *args],
        capture_output=True,
        check=False,
        cwd=tmp_path,
        env=env,
        text=True,
        timeout=120,
    )


def test_lake_gc_without_credentials_prints_a_message_through_the_script(
    tmp_path: Path,
) -> None:
    completed = foz_script(tmp_path, "lake", "gc")
    assert completed.returncode == EXIT_FAILED
    assert completed.stderr.strip() == f"Error: {NO_LAKE}"
    assert completed.stdout == ""


def test_an_invalid_setting_is_reported_before_any_command_runs(
    tmp_path: Path,
) -> None:
    completed = foz_script(
        tmp_path, "--help", FOZ_LAKE_DUCKDB_THREADS=f"0-{CANARY}", FOZ_TIMEZONE="UTC"
    )
    assert completed.returncode == EXIT_FAILED
    assert completed.stderr.startswith("Error: invalid settings:")
    assert "FOZ_LAKE_DUCKDB_THREADS" in completed.stderr
    assert CANARY not in completed.stderr
    assert "Traceback" not in completed.stderr


class UnexpectedError(Exception):
    pass


class RefusedError(FozError):
    pass


def failing(error: Exception) -> click.Group:
    @click.group(cls=FozGroup)
    def cli() -> None:
        pass

    @cli.command()
    def run() -> None:
        raise error

    return cli


def test_a_foz_error_ends_as_one_line_with_exit_1() -> None:
    result = CliRunner().invoke(failing(RefusedError("no good\n  reason")), ["run"])
    assert result.exit_code == EXIT_FAILED
    assert result.output == "Error: no good reason\n"


def test_a_bug_keeps_its_traceback() -> None:
    error = UnexpectedError("bug")
    result = CliRunner().invoke(failing(error), ["run"])
    assert result.exception is error
    assert result.exit_code == EXIT_FAILED


def test_usage_errors_keep_their_exit_code() -> None:
    result = CliRunner().invoke(failing(click.UsageError("bad flag")), ["run"])
    assert result.exit_code == EXIT_USAGE
    assert "bad flag" in result.output


def test_an_exit_code_set_by_a_command_passes_through() -> None:
    result = CliRunner().invoke(failing(click.exceptions.Exit(EXIT_CUSTOM)), ["run"])
    assert result.exit_code == EXIT_CUSTOM


def test_nested_groups_are_covered_too() -> None:
    cli = failing(RefusedError("nope"))
    inner = click.Group(name="inner")
    cli.add_command(inner)

    @inner.command()
    def leaf() -> None:
        raise RefusedError("deep")

    result = CliRunner().invoke(cli, ["inner", "leaf"])
    assert result.exit_code == EXIT_FAILED
    assert result.output == "Error: deep\n"


def test_a_foz_error_without_a_message_names_its_class() -> None:
    assert describe_failure(RefusedError()) == "RefusedError"


def test_a_configuration_error_is_both_a_foz_error_and_a_value_error() -> None:
    error = ConfigurationError("FOZ_X must be set")
    assert isinstance(error, FozError)
    assert isinstance(error, ValueError)
    assert describe_failure(error) == "FOZ_X must be set"


def test_a_lake_connection_error_says_which_resource() -> None:
    error = LakeConnectionError("httpfs is missing\nrun the installer")
    assert describe_failure(error) == "cannot open the lake: httpfs is missing"


def test_postgres_errors_keep_only_the_first_line() -> None:
    error = OperationalError('connection refused\nDETAIL: host "db"')
    assert describe_failure(error) == "cannot connect to Postgres: connection refused"


def test_a_refused_connection_is_reported() -> None:
    error = ConnectionRefusedError(61, "Connect call failed")
    message = describe_failure(error)
    assert message is not None
    assert message.startswith("cannot connect: ")


def test_missing_lake_credentials_name_the_variables() -> None:
    for error in (
        NoCredentialsError(),
        PartialCredentialsError(provider="env", cred_var="secret_key"),
    ):
        message = describe_failure(error)
        assert message is not None
        assert "FOZ_LAKE_ACCESS_KEY" in message
        assert "FOZ_LAKE_SECRET_KEY" in message


URL = f"http://user:{CANARY}@lake.example:9100/bucket/key?X-Amz-Signature={CANARY}"


@pytest.mark.parametrize(
    "error",
    [
        EndpointConnectionError(endpoint_url=URL),
        ConnectTimeoutError(endpoint_url=URL),
    ],
)
def test_an_unreachable_lake_names_the_host_only(error: Exception) -> None:
    assert describe_failure(error) == "cannot reach the lake at lake.example:9100"


def test_an_unreachable_lake_without_a_url_still_reads_well() -> None:
    assert describe_failure(EndpointConnectionError(endpoint_url="")) == (
        "cannot reach the lake"
    )


def test_a_lake_refusal_names_the_operation_and_the_code_only() -> None:
    error = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": CANARY}}, "PutObject"
    )
    assert describe_failure(error) == "the lake refused PutObject: AccessDenied"


def test_a_lake_refusal_without_a_code_is_still_reported() -> None:
    assert describe_failure(ClientError({}, "GetObject")) == (
        "the lake refused GetObject: unknown"
    )


def test_other_botocore_errors_are_bugs_or_unclassified() -> None:
    error = ReadTimeoutError(endpoint_url=URL)
    assert describe_failure(error) is None


@pytest.mark.parametrize(
    "error", [ValueError("x"), KeyError("x"), RuntimeError("x"), OSError("x")]
)
def test_bugs_are_not_described(error: Exception) -> None:
    assert describe_failure(error) is None


def settings_error(monkeypatch: pytest.MonkeyPatch, **env: str) -> ValidationError:
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError) as caught:
        Settings.load(env_file=None)
    return caught.value


def test_an_invalid_setting_names_the_variable_and_never_its_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    error = settings_error(monkeypatch, FOZ_LAKE_DUCKDB_THREADS=CANARY)
    message = describe_failure(error)
    assert message is not None
    assert message.startswith("invalid settings: FOZ_LAKE_DUCKDB_THREADS: ")
    assert CANARY not in message
    assert CANARY in str(error)


def test_api_settings_use_their_own_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_API_MAX_STREAMS", "0")
    with pytest.raises(ValidationError) as caught:
        ApiSettings.load(env_file=None)
    message = describe_failure(caught.value)
    assert message is not None
    assert message.startswith("invalid settings: FOZ_API_MAX_STREAMS: ")


def test_a_rule_across_settings_has_no_variable_to_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("FOZ_API_POOL_MAX_SIZE", "2")
    with pytest.raises(ValidationError) as caught:
        ApiSettings.load(env_file=None)
    message = describe_failure(caught.value)
    assert message is not None
    assert "max_streams must be below pool_max_size" in message


def test_a_validation_error_of_any_other_model_is_not_a_setting() -> None:
    class Row(BaseModel):
        count: int

    with pytest.raises(ValidationError) as caught:
        Row.model_validate({"count": "many"})
    assert describe_failure(caught.value) is None
