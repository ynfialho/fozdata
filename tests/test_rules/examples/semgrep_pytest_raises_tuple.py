"""Violates pytest-raises-tuple-without-match: a broad class in a tuple."""

import duckdb
import psycopg
import pytest


def test_database_errors_are_not_told_apart() -> None:
    with pytest.raises((psycopg.Error, duckdb.Error)):  # expect
        raise duckdb.Error

    with pytest.raises((ValueError, psycopg.Error)):  # expect
        raise ValueError

    with pytest.raises(  # expect
        (
            duckdb.Error,
            psycopg.Error,
        )
    ):
        raise duckdb.Error

    with pytest.raises((OSError, Exception)):  # expect
        raise OSError
