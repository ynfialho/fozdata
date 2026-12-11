"""Read Parquet bytes in tests, typed for pyright strict."""

from typing import Any, Protocol, cast

import pyarrow as pa
import pyarrow.parquet as pq


class Rows(Protocol):
    """What tests read from a Parquet table."""

    @property
    def column_names(self) -> list[str]: ...

    def to_pylist(self) -> list[dict[str, Any]]: ...


class _Reader(Protocol):
    def read(self) -> Rows: ...


def read_parquet(data: bytes) -> Rows:
    """Return the table a Parquet file holds."""
    reader = cast("_Reader", pq.ParquetFile(pa.BufferReader(data)))
    return reader.read()


def parquet_types(data: bytes) -> dict[str, str]:
    """Return the Arrow type of each column of a Parquet file, as text."""
    schema = pq.ParquetFile(pa.BufferReader(data)).schema_arrow
    pairs = zip(schema.names, schema.types, strict=True)
    return {name: str(kind) for name, kind in pairs}
