"""Allowed by pytest-raises-tuple-without-match: the cause is named."""

import duckdb
import psycopg
import pytest
from psycopg import Error as PsycopgError


def test_a_message_names_the_cause() -> None:
    with pytest.raises((psycopg.Error, duckdb.Error), match="out of range"):
        raise duckdb.Error("out of range")

    with pytest.raises(
        (Exception, ValueError),
        match="out of range",
    ):
        raise ValueError("out of range")


def test_a_tuple_of_specific_classes_needs_no_match() -> None:
    with pytest.raises((KeyError, IndexError)):
        raise KeyError

    with pytest.raises((psycopg.errors.DataError, duckdb.ConversionException)):
        raise duckdb.ConversionException


class Error(Exception):
    pass


def test_a_local_class_named_error_is_not_a_database_error() -> None:
    with pytest.raises((Error, ValueError)):
        raise Error

    with pytest.raises((PsycopgError, ValueError), match="out of range"):
        raise ValueError("out of range")


def test_expected_exception_keyword_with_a_message() -> None:
    with pytest.raises(
        expected_exception=(psycopg.Error, duckdb.Error), match="out of range"
    ):
        raise duckdb.Error("out of range")

    with pytest.raises(
        (psycopg.Error, duckdb.Error), match="out of range", check=bool
    ):
        raise duckdb.Error("out of range")
