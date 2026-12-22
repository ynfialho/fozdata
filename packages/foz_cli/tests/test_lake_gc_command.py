"""Tests for ``foz lake gc`` against the local MinIO."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from click.testing import CliRunner
from fake_source.lake import connect_minio, minio_settings
from foz_cli.lake_gc import lake_command
from foz_lake.retention import RunLake
from foz_lake.silver import ULID_DIGITS, SilverRelease, published_key

NOW = datetime(2026, 12, 18, 12, tzinfo=UTC)
FIRST_DOOMED_AGE = 30


def ulid_at(when: datetime, serial: int) -> str:
    value = (int(when.timestamp() * 1000) << 80) | serial
    return "".join(
        ULID_DIGITS[(value >> (5 * shift)) & 31] for shift in range(25, -1, -1)
    )


def days_ago(days: int, serial: int) -> str:
    return ulid_at(NOW - timedelta(days=days), serial)


@pytest.fixture
def run_lake() -> RunLake:
    with pytest.MonkeyPatch.context() as patch:
        settings = minio_settings(patch)
    connect_minio(settings)
    return RunLake.from_settings(settings)


@pytest.fixture
def root() -> str:
    return f"tests/gc/{uuid.uuid4().hex}/"


def write_run(lake: RunLake, run_id: str, root: str) -> set[str]:
    keys = {
        f"{root}silver/_runs/{run_id}/pncp/procurements.parquet",
        f"{root}gold/_runs/{run_id}/awards.parquet",
    }
    for key in keys:
        lake.put_bytes(key, b"data")
    return keys


def publish(lake: RunLake, publish_id: str, run_id: str, root: str) -> None:
    release = SilverRelease(
        publish_id=publish_id,
        run_id=run_id,
        files={
            "pncp/procurements": f"silver/_runs/{run_id}/pncp/procurements.parquet",
            "gold/awards": f"gold/_runs/{run_id}/awards.parquet",
        },
    )
    lake.put_bytes(f"{root}{published_key(publish_id)}", release.to_json())


def invoke(lake: RunLake, root: str, *arguments: str) -> tuple[int, str]:
    command = lake_command(lambda: lake, lambda: NOW)
    result = CliRunner().invoke(command, ["gc", "--root", root, *arguments])
    return result.exit_code, result.output


def seed(lake: RunLake, root: str) -> tuple[set[str], set[str]]:
    doomed: set[str] = set()
    for index, age in enumerate([40, 30, 20, 15, 10]):
        run_id = days_ago(age, index)
        keys = write_run(lake, run_id, root)
        if age >= FIRST_DOOMED_AGE:
            doomed |= keys
        publish(lake, days_ago(age, 100 + index), run_id, root)
    failed = days_ago(12, 50)
    doomed |= write_run(lake, failed, root)
    write_run(lake, days_ago(1, 60), root)
    lake.put_bytes(f"{root}silver/_runs/manual/x.parquet", b"x")
    lake.put_bytes(f"{root}bronze/pncp/2026-01-01/part.parquet", b"x")
    return doomed, set(lake.list(root))


def test_dry_run_reports_and_deletes_nothing(run_lake: RunLake, root: str) -> None:
    doomed, before = seed(run_lake, root)
    code, output = invoke(run_lake, root)
    assert code == 0, output
    assert f"delete run {days_ago(40, 0)}: 2 objects, 8 bytes" in output
    assert f"delete run {days_ago(12, 50)}: 2 objects, 8 bytes" in output
    assert f"keep run {days_ago(1, 60)}: young" in output
    assert f"keep run {days_ago(10, 4)}: referenced" in output
    assert f"leave {root}silver/_runs/manual/ alone" in output
    assert "kept: referenced 3, young 1" in output
    assert "to delete: 3 runs, 6 objects, 24 bytes" in output
    assert "dry run: nothing deleted" in output
    assert set(run_lake.list(root)) == before
    assert doomed < before


def test_apply_deletes_only_unreferenced_old_runs(run_lake: RunLake, root: str) -> None:
    doomed, before = seed(run_lake, root)
    code, output = invoke(run_lake, root, "--apply")
    assert code == 0, output
    assert "deleted 6 objects from 3 runs" in output
    assert set(run_lake.list(root)) == before - doomed
    assert run_lake.exists(f"{root}bronze/pncp/2026-01-01/part.parquet")
    assert run_lake.exists(f"{root}silver/_runs/manual/x.parquet")


def test_options_widen_what_is_kept(run_lake: RunLake, root: str) -> None:
    _, before = seed(run_lake, root)
    code, output = invoke(
        run_lake, root, "--keep-releases", "5", "--min-age-days", "13", "--apply"
    )
    assert code == 0, output
    assert "deleted 0 objects from 0 runs" in output
    assert set(run_lake.list(root)) == before


@pytest.mark.parametrize("age", ["0", "-1", "2"])
def test_rejects_a_minimum_age_below_three_days(
    run_lake: RunLake, root: str, age: str
) -> None:
    _, before = seed(run_lake, root)
    code, output = invoke(run_lake, root, "--min-age-days", age, "--apply")
    assert code == 1
    assert output.count("\n") == 1
    assert "min_age_days must be at least 3" in output
    assert set(run_lake.list(root)) == before


def test_accepts_the_minimum_age_of_three_days(run_lake: RunLake, root: str) -> None:
    seed(run_lake, root)
    code, output = invoke(run_lake, root, "--min-age-days", "3")
    assert code == 0, output


def test_refuses_without_publication_records(run_lake: RunLake, root: str) -> None:
    keys = write_run(run_lake, days_ago(40, 0), root)
    code, output = invoke(run_lake, root, "--apply")
    assert code != 0
    assert "refusing to collect: no publication record" in output
    assert set(run_lake.list(root)) == keys


def test_refuses_when_the_newest_record_is_malformed(
    run_lake: RunLake, root: str
) -> None:
    _, before = seed(run_lake, root)
    run_lake.put_bytes(f"{root}{published_key(days_ago(0, 999))}", b"{")
    code, output = invoke(run_lake, root, "--apply")
    assert code != 0
    assert "cannot be read" in output
    assert set(run_lake.list(root)) == before | {
        f"{root}{published_key(days_ago(0, 999))}"
    }
