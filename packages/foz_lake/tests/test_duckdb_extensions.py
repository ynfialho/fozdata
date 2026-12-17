"""The extension installer, with DuckDB faked so nothing is downloaded."""

import pytest
from foz_common.settings import Settings
from foz_lake import duckdb_extensions


class FakeConnection:
    def __init__(self, config: dict[str, object]) -> None:
        self.config = config
        self.statements: list[str] = []
        self.closed = False

    def execute(self, statement: str) -> None:
        self.statements.append(statement)

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> list[FakeConnection]:
    made: list[FakeConnection] = []

    def connect(config: dict[str, object]) -> FakeConnection:
        made.append(FakeConnection(config))
        return made[-1]

    monkeypatch.setattr("foz_lake.duckdb_extensions.duckdb.connect", connect)
    return made


def test_install_uses_the_configured_directory(fake: list[FakeConnection]) -> None:
    settings = Settings.model_validate({"lake_duckdb_extension_directory": "/opt/ext"})
    assert duckdb_extensions.install(settings) == ["httpfs"]
    (con,) = fake
    assert con.config["extension_directory"] == "/opt/ext"
    assert con.statements == ["INSTALL httpfs"]
    assert con.closed


def test_main_reports_what_it_installed(
    fake: list[FakeConnection],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_EXTENSION_DIRECTORY", "")
    monkeypatch.chdir("/")
    duckdb_extensions.main()
    assert capsys.readouterr().out == (
        "installed httpfs into the DuckDB default directory\n"
    )
    assert len(fake) == 1
