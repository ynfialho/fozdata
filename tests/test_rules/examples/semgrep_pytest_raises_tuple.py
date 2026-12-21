"""Violates pytest-raises-tuple-without-match: a broad class in a tuple."""

import duckdb
import duckdb as dd
import psycopg
import psycopg as pg
import pytest
from duckdb import Error as DuckError
from psycopg import Error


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


def test_imported_names_are_resolved() -> None:
    with pytest.raises((pg.Error, dd.ConversionException)):  # expect
        raise dd.ConversionException

    with pytest.raises((Error, duckdb.ConversionException)):  # expect
        raise duckdb.ConversionException

    with pytest.raises((psycopg.errors.DataError, DuckError)):  # expect
        raise DuckError

    with pytest.raises((dd.Error, KeyError)):  # expect
        raise KeyError


def check(error: BaseException) -> bool:
    return True


def test_other_call_forms_are_not_a_message() -> None:
    with pytest.raises((psycopg.Error, duckdb.Error), match=""):  # expect
        raise duckdb.Error

    with pytest.raises((psycopg.Error, duckdb.Error), check=check):  # expect
        raise duckdb.Error

    pytest.raises((psycopg.Error, duckdb.Error), lambda: None)  # expect

    with pytest.raises(expected_exception=(psycopg.Error, duckdb.Error)):  # expect
        raise duckdb.Error

    with pytest.raises(expected_exception=(Exception, KeyError), match=""):  # expect
        raise KeyError
