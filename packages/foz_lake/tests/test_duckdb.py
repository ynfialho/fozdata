"""DuckDB on the lake: unit tests plus a round trip through the local MinIO."""

import pytest
from foz_common.settings import Settings
from foz_lake import LakeClient
from foz_lake.duckdb import LakeConnectionError, connect, lake_url

HIDDEN_VALUE = "not-a-real-credential-value"
DEFAULT_THREADS = 2
CUSTOM_THREADS = 4


def _settings(**overrides: object) -> Settings:
    values: dict[str, object] = {
        "lake_endpoint_url": "http://localhost:9000",
        "lake_bucket": "lumescope-lake",
        "lake_access_key": "key-id",
        "lake_secret_key": HIDDEN_VALUE,
    }
    values.update(overrides)
    return Settings.model_validate(values)


def test_lake_url_joins_bucket_and_path() -> None:
    settings = _settings()
    assert lake_url(settings, "gold/x.parquet") == "s3://lumescope-lake/gold/x.parquet"
    assert lake_url(settings, "/gold/x.parquet") == "s3://lumescope-lake/gold/x.parquet"


def test_settings_defaults_for_duckdb() -> None:
    settings = Settings.model_validate({})
    assert settings.lake_duckdb_memory_limit == "256MB"
    assert settings.lake_duckdb_threads == DEFAULT_THREADS


def test_settings_read_duckdb_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_MEMORY_LIMIT", "512MB")
    monkeypatch.setenv("FOZ_LAKE_DUCKDB_THREADS", "4")
    settings = Settings.load(env_file=None)
    assert settings.lake_duckdb_memory_limit == "512MB"
    assert settings.lake_duckdb_threads == CUSTOM_THREADS


def test_threads_must_be_positive() -> None:
    with pytest.raises(ValueError, match="greater than or equal to 1"):
        _settings(lake_duckdb_threads=0)


def test_connect_needs_credentials() -> None:
    with pytest.raises(LakeConnectionError, match="FOZ_LAKE_ACCESS_KEY"):
        connect(_settings(lake_access_key=None))


def test_connect_applies_limits_and_secret() -> None:
    con = connect(_settings(lake_duckdb_memory_limit="300MB", lake_duckdb_threads=3))
    try:
        values = dict(
            con.execute(
                "SELECT name, value FROM duckdb_settings() WHERE name IN "
                "('threads', 'enable_progress_bar', 'parquet_metadata_cache', "
                "'enable_external_file_cache')"
            ).fetchall()
        )
        assert values == {
            "threads": "3",
            "enable_progress_bar": "false",
            "parquet_metadata_cache": "true",
            "enable_external_file_cache": "true",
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


def test_failed_setup_hides_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_args: object, **_kwargs: object) -> str:
        return f"CREATE HIDDEN_VALUE broken ({HIDDEN_VALUE}"

    monkeypatch.setattr("foz_lake.duckdb._secret_sql", broken)
    with pytest.raises(LakeConnectionError) as caught:
        connect(_settings())
    assert HIDDEN_VALUE not in str(caught.value)
    assert caught.value.__cause__ is None
    assert caught.value.__suppress_context__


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


def test_https_endpoint_uses_ssl() -> None:
    con = connect(_settings(lake_endpoint_url="https://storage.example"))
    try:
        row = con.execute(
            "SELECT secret_string FROM duckdb_secrets() WHERE name = 'lake'"
        ).fetchone()
    finally:
        con.close()
    assert row is not None
    assert "use_ssl=true" in row[0]
    assert "endpoint=storage.example" in row[0]
    assert HIDDEN_VALUE not in row[0]
