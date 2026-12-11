"""Violates offset-in-lume-api-sql: the API paginates by cursor, never OFFSET."""

from typing import Any

NOT_SUPPORTED = "offset pagination is not supported"


def page_query(table: str, limit: int, page: int) -> str:
    return f"SELECT * FROM {table} LIMIT {limit} OFFSET {page * limit}"  # expect


def page_query_params() -> str:
    return "SELECT * FROM gold.awards LIMIT $1 OFFSET $2"  # expect


def page_builder(query: Any) -> Any:
    return query.offset(100)  # expect


def page_limit(query: Any) -> Any:
    return query.limit(10, offset=20)  # expect
