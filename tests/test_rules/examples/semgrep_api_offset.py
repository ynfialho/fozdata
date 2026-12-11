"""Violates offset-in-lume-api-sql: the API paginates by cursor, never OFFSET."""


def page_query(table: str, limit: int, page: int) -> str:
    return f"SELECT * FROM {table} ORDER BY row_id LIMIT {limit} OFFSET {page * limit}"
