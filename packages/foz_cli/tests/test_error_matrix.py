"""Every command, in every way its services can be missing, ends in one line."""

import os
import socket
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

import click
import pytest
from click.testing import CliRunner
from foz_cli.main import build_cli

CANARY_DB = "hunter2-database-password"
CANARY_LAKE = "hunter2-lake-secret"
EXIT_FAILED = 1
EXIT_USAGE = 2
NO_LAKE = "FOZ_LAKE_ACCESS_KEY and FOZ_LAKE_SECRET_KEY must be set"
NO_POSTGRES = "cannot connect to Postgres:"
NO_VALKEY = "cannot connect to Valkey:"
BAD_ENDPOINT = "FOZ_LAKE_ENDPOINT_URL must be http(s)://host[:port]"
SINCE = ("pncp", "awards", "--since", "2024-01-01")
KEY = ("--account", "acme", "--plan", "free")


@dataclass(frozen=True)
class Outcome:
    args: tuple[str, ...] = ()
    exit_code: int = EXIT_FAILED
    message: str = ""


@dataclass(frozen=True)
class Scenario:
    default: Outcome | None
    outcomes: Mapping[str, Outcome | None] = field(
        default_factory=dict[str, Outcome | None]
    )

    def outcome(self, command: str) -> Outcome | None:
        return self.outcomes.get(command, self.default)


NO_PROJECT = Outcome(exit_code=EXIT_USAGE, message="no transform/dbt_project.yml")
NO_FEATURES = Outcome(exit_code=EXIT_USAGE, message="no features/ folder")
SCENARIOS = {
    "no_lake": Scenario(
        Outcome(),
        {
            "bench": Outcome(message=NO_POSTGRES),
            "export-worker": Outcome(("--once",), message=NO_POSTGRES),
            "history": Outcome(("awards",), message=f"cannot open the lake: {NO_LAKE}"),
            "ingest": Outcome(SINCE, message=NO_LAKE),
            "keys create": Outcome(KEY, message=NO_POSTGRES),
            "lake gc": Outcome(message=NO_LAKE),
            "load": Outcome(SINCE, message=NO_POSTGRES),
            "prune": Outcome(("awards",), message=NO_LAKE),
            "publish": Outcome(("awards",), message=NO_POSTGRES),
            "snapshot": Outcome(("awards", "--full"), message=NO_LAKE),
            "transform": NO_PROJECT,
            "verify": NO_FEATURES,
        },
    ),
    "postgres_down": Scenario(
        Outcome(message=NO_POSTGRES),
        {
            "export-worker": Outcome(("--once",), message=NO_POSTGRES),
            "history": Outcome(("awards", "--backfill"), message=NO_POSTGRES),
            "ingest": None,
            "keys create": Outcome(KEY, message=NO_POSTGRES),
            "lake gc": None,
            "load": Outcome(SINCE, message=NO_POSTGRES),
            "prune": Outcome(("awards",), message=NO_POSTGRES),
            "publish": Outcome(("awards",), message=NO_POSTGRES),
            "snapshot": Outcome(("awards", "--full"), message=NO_POSTGRES),
            "transform": NO_PROJECT,
            "verify": NO_FEATURES,
        },
    ),
    "bad_endpoint": Scenario(
        Outcome(message=NO_POSTGRES),
        {
            "export-worker": Outcome(("--once",), message=NO_POSTGRES),
            "history": Outcome(("awards",), message=BAD_ENDPOINT),
            "ingest": Outcome(SINCE, message=BAD_ENDPOINT),
            "keys create": Outcome(KEY, message=NO_POSTGRES),
            "lake gc": Outcome(message=BAD_ENDPOINT),
            "load": Outcome(SINCE, message=NO_POSTGRES),
            "prune": Outcome(("awards",), message=BAD_ENDPOINT),
            "publish": Outcome(("awards",), message=NO_POSTGRES),
            "snapshot": Outcome(("awards", "--full"), message=BAD_ENDPOINT),
            "transform": NO_PROJECT,
            "verify": NO_FEATURES,
        },
    ),
    "valkey_down": Scenario(
        None,
        {
            "export-worker": Outcome(("--once",), message=NO_VALKEY),
        },
    ),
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
CASES = [
    pytest.param(scenario, command, id=f"{scenario}-{command.replace(' ', '_')}")
    for scenario in SCENARIOS
    for command in COMMANDS
    if SCENARIOS[scenario].outcome(command) is not None
]


def closed_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def configure(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, scenario: str, scratch: str | None
) -> None:
    for name in [name for name in os.environ if name.startswith("FOZ_")]:
        monkeypatch.delenv(name)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FOZ_VALKEY_URL", f"redis://localhost:{closed_port()}/0")
    database = f"postgresql://foz:{CANARY_DB}@localhost:{closed_port()}/foz"
    monkeypatch.setenv("FOZ_DATABASE_URL", scratch or database)
    if scenario != "no_lake":
        monkeypatch.setenv("FOZ_LAKE_ACCESS_KEY", "lake-key")
        monkeypatch.setenv("FOZ_LAKE_SECRET_KEY", CANARY_LAKE)
    if scenario == "bad_endpoint":
        monkeypatch.setenv("FOZ_LAKE_ENDPOINT_URL", "localhost:9000")


def test_every_expectation_names_a_registered_command() -> None:
    for scenario in SCENARIOS.values():
        assert set(scenario.outcomes) <= set(COMMANDS)


@pytest.mark.parametrize(("scenario", "command"), CASES)
def test_a_command_reports_one_line_and_no_traceback(
    scenario: str,
    command: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    request: pytest.FixtureRequest,
) -> None:
    outcome = SCENARIOS[scenario].outcome(command)
    assert outcome is not None
    scratch: str | None = (
        request.getfixturevalue("billing_db") if scenario == "valkey_down" else None
    )
    configure(monkeypatch, tmp_path, scenario, scratch)
    result = CliRunner().invoke(build_cli(), [*command.split(), *outcome.args])
    assert result.exit_code == outcome.exit_code, result.output
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert "Traceback" not in result.output
    assert "Error: " in result.output
    assert outcome.message in result.output
    assert CANARY_DB not in result.output
    assert CANARY_LAKE not in result.output
