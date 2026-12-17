"""DuckDB on the lake: unit tests plus a round trip through the local MinIO.

Tests that open a connection need httpfs installed beforehand with
``python -m foz_lake.duckdb_extensions`` (scripts/check.sh does it); they never
download it themselves.
"""

import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest
from foz_common.settings import Settings
from foz_lake import LakeClient
from foz_lake.duckdb import (
    INSTALL_COMMAND,
    LakeConnectionError,
    connect,
    extension_config,
    lake_url,
)

HIDDEN_VALUE = "not-a-real-credential-value"
DEFAULT_THREADS = 2
CUSTOM_THREADS = 4
DUCKDB_ENV = (
    "FOZ_LAKE_DUCKDB_MEMORY_LIMIT",
    "FOZ_LAKE_DUCKDB_THREADS",
    "FOZ_LAKE_DUCKDB_EXTENSION_DIRECTORY",
    "FOZ_LAKE_DUCKDB_TEMP_DIRECTORY",
)


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "lake_endpoint_url": "http://localhost:9000",
        "lake_bucket": "lumescope-lake",
        "lake_access_key": "key-id",
        "lake_secret_key": HIDDEN_VALUE,
    }
    values.update(overrides)
    factory = cast("Callable[..., Settings]", Settings)
    return factory(_env_file=None, **values)


def _secret_string(settings: Settings) -> str:
    con = connect(settings)
    try:
        row = con.execute(
            "SELECT secret_string FROM duckdb_secrets() WHERE name = 'lake'"
        ).fetchone()
    finally:
        con.close()
    assert row is not None
    return str(row[0])


def test_lake_url_joins_bucket_and_path() -> None:
    settings = _settings()
    assert lake_url(settings, "gold/x.parquet") == "s3://lumescope-lake/gold/x.parquet"
    assert lake_url(settings, "/gold/x.parquet") == "s3://lumescope-lake/gold/x.parquet"


def test_settings_defaults_for_duckdb(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in DUCKDB_ENV:
        monkeypatch.delenv(name, raising=False)
    settings = Settings.load(env_file=None)
    assert settings.lake_duckdb_memory_limit == "256MB"
    assert settings.lake_duckdb_threads == DEFAULT_THREADS
    assert settings.lake_duckdb_extension_directory is None


def test_settings_read_duckdb_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_MEMORY_LIMIT", "512MB")
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_THREADS", "4")
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_EXTENSION_DIRECTORY", "/opt/ext")
    settings = Settings.load(env_file=None)
    assert settings.lake_duckdb_memory_limit == "512MB"
    assert settings.lake_duckdb_threads == CUSTOM_THREADS
    assert settings.lake_duckdb_extension_directory == "/opt/ext"


def test_blank_extension_directory_is_none() -> None:
    assert (
        _settings(lake_duckdb_extension_directory="").lake_duckdb_extension_directory
        is None
    )


def test_temp_directory_defaults_under_system_tmp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FOZ_LAKE_DUCKDB_TEMP_DIRECTORY", raising=False)
    expected = Path(tempfile.gettempdir()) / "foz-duckdb"
    assert Settings.load(env_file=None).lake_duckdb_temp_directory == str(expected)
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_TEMP_DIRECTORY", "/var/spill")
    assert Settings.load(env_file=None).lake_duckdb_temp_directory == "/var/spill"


def test_connect_sets_the_spill_directory(tmp_path: Path) -> None:
    spill = tmp_path / "spill"
    con = connect(_settings(lake_duckdb_temp_directory=str(spill)))
    try:
        row = con.execute("SELECT current_setting('temp_directory')").fetchone()
    finally:
        con.close()
    assert row == (str(spill),)


def test_threads_must_be_positive() -> None:
    with pytest.raises(ValueError, match="greater than or equal to 1"):
        _settings(lake_duckdb_threads=0)


def test_extension_config_never_downloads() -> None:
    config = extension_config(_settings(lake_duckdb_extension_directory="/opt/ext"))
    assert config == {
        "autoinstall_known_extensions": False,
        "autoload_known_extensions": False,
        "extension_directory": "/opt/ext",
    }
    unset = extension_config(_settings(lake_duckdb_extension_directory=None))
    assert "extension_directory" not in unset


def test_connect_needs_credentials() -> None:
    with pytest.raises(LakeConnectionError, match="FOZ_LAKE_ACCESS_KEY"):
        connect(_settings(lake_access_key=None))


@pytest.mark.parametrize(
    "endpoint",
    [
        "localhost:9000",
        "ftp://localhost:9000",
        "http://",
        "http://localhost:9000/bucket",
        "http://localhost:9000?x=1",
        "http://user:pw@localhost:9000",
    ],
)
def test_connect_rejects_bad_endpoints(endpoint: str) -> None:
    with pytest.raises(LakeConnectionError, match="FOZ_LAKE_ENDPOINT_URL"):
        connect(_settings(lake_endpoint_url=endpoint))


def test_missing_httpfs_names_the_install_command(tmp_path: Path) -> None:
    with pytest.raises(LakeConnectionError, match=INSTALL_COMMAND):
        connect(_settings(lake_duckdb_extension_directory=str(tmp_path)))


def test_connect_applies_limits_and_secret() -> None:
    con = connect(_settings(lake_duckdb_memory_limit="300MB", lake_duckdb_threads=3))
    try:
        values = dict(
            con.execute(
                "SELECT name, value FROM duckdb_settings() WHERE name IN "
                "('threads', 'enable_progress_bar', 'parquet_metadata_cache', "
                "'enable_external_file_cache', 'autoinstall_known_extensions')"
            ).fetchall()
        )
        assert values == {
            "threads": "3",
            "enable_progress_bar": "false",
            "parquet_metadata_cache": "true",
            "enable_external_file_cache": "true",
            "autoinstall_known_extensions": "false",
        }
        limit = con.execute("SELECT current_setting('memory_limit')").fetchone()
        assert limit is not None
        assert str(limit[0]).endswith("MiB")
        secret = con.execute(
            "SELECT type FROM duckdb_secrets() WHERE name = 'lake'"
        ).fetchone()
        assert secret == ("s3",)
    finally:
        con.close()


def test_failed_secret_hides_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_args: object, **_kwargs: object) -> str:
        return f"CREATE SECRET broken ({HIDDEN_VALUE}"

    monkeypatch.setattr("foz_lake.duckdb._secret_sql", broken)
    with pytest.raises(LakeConnectionError) as caught:
        connect(_settings())
    assert HIDDEN_VALUE not in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__context__ is None


def test_failed_setting_propagates(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "foz_lake.duckdb.SETUP_STATEMENTS", ("SET no_such_setting = 1",)
    )
    with pytest.raises(Exception, match="no_such_setting"):
        connect(_settings())


def test_https_endpoint_uses_ssl() -> None:
    secret = _secret_string(_settings(lake_endpoint_url="https://storage.example"))
    assert "use_ssl=true" in secret
    assert "endpoint=storage.example" in secret
    assert "url_style=path" in secret
    assert HIDDEN_VALUE not in secret


def test_no_endpoint_uses_regional_aws() -> None:
    secret = _secret_string(_settings(lake_endpoint_url=None, lake_region="sa-east-1"))
    assert "endpoint=" not in secret
    assert "use_ssl=false" not in secret
    assert "url_style=" not in secret
    assert "region=sa-east-1" in secret


def test_parquet_round_trip_on_minio(
    lake: LakeClient, lake_settings: Settings, prefix: str
) -> None:
    url = lake_url(lake_settings, f"{prefix}rows.parquet")
    con = connect(lake_settings)
    try:
        con.sql(
            "SELECT range AS id, 'row-' || range AS name FROM range(5)"
        ).write_parquet(url)
        rows = con.read_parquet(url).order("id").fetchall()
    finally:
        con.close()
    assert rows == [(i, f"row-{i}") for i in range(5)]
    assert lake.exists(f"{prefix}rows.parquet")
