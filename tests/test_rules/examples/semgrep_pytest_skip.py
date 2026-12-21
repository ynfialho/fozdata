"""Violates pytest-skip-outside-services: a service helper that skips."""

import os

import pytest
from psycopg import OperationalError, connect


def connect_postgres(url: str):
    try:
        return connect(url)
    except OperationalError as error:
        if os.environ.get("CI") == "true":
            pytest.fail(str(error))
        pytest.skip(f"Postgres is unreachable: {error}")  # expect


@pytest.mark.skipif(not os.environ.get("FOZ_DATABASE_URL"), reason="no database")  # expect
def test_needs_postgres() -> None:
    assert connect_postgres("postgresql://localhost/foz")


@pytest.mark.skip(reason="later")  # expect
def test_later() -> None:
    assert True
