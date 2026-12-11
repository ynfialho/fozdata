import csv
import io
import json
import zipfile
from collections.abc import Iterator, Sequence
from datetime import date
from typing import IO, Any

from lume_ingest.contract import HttpClient, HttpConfig, Partition

SHARE_ID = "YggdBLfdninEJX9"
SHARD_COUNT = 10
ENCODING = "latin-1"
DELIMITER = ";"
STREAM_CHUNK = 1 << 20
MONTHS_PER_YEAR = 12

HTTP_CONFIG = HttpConfig(
    base_url="https://arquivos.receitafederal.gov.br",
    requests_per_second=0.2,
    timeout_s=600.0,
    max_retries=5,
)


class ReceitaFormatError(ValueError):
    """Raised when a downloaded archive does not have the documented layout."""


def month_keys(since: date, until: date) -> list[str]:
    """Return the YYYY-MM keys of every month touched by since..until."""
    keys: list[str] = []
    year, month = since.year, since.month
    while (year, month) <= (until.year, until.month):
        keys.append(f"{year:04d}-{month:02d}")
        year, month = (year, month + 1) if month < MONTHS_PER_YEAR else (year + 1, 1)
    return keys


def shard_names(prefix: str) -> list[str]:
    """Return the upstream file names of one dataset, such as Empresas0.zip."""
    return [f"{prefix}{index}.zip" for index in range(SHARD_COUNT)]


def download_archive(
    partition: Partition, http: HttpClient, prefix: str
) -> Iterator[bytes]:
    """Stream one ZIP holding every shard of ``prefix`` for the month.

    The share builds it on the fly, stored without recompression, so each
    member is the original monthly ZIP.
    """
    path = f"/public.php/dav/files/{SHARE_ID}/{partition.key}/"
    params = {
        "accept": "zip",
        "files": json.dumps(shard_names(prefix), separators=(",", ":")),
    }
    return http.get_stream(path, params)


def parse_archive(
    raw: IO[bytes], prefix: str, columns: Sequence[str]
) -> Iterator[dict[str, Any]]:
    """Yield one record per CSV row of every shard inside the archive."""
    with zipfile.ZipFile(raw) as outer:
        names = sorted(outer.namelist())
        expected = sorted(shard_names(prefix))
        if names != expected:
            msg = f"archive members {names} differ from {expected}"
            raise ReceitaFormatError(msg)
        for name in expected:
            with outer.open(name) as member:
                yield from _parse_shard(io.BytesIO(member.read()), name, columns)


def _parse_shard(
    data: IO[bytes], shard: str, columns: Sequence[str]
) -> Iterator[dict[str, Any]]:
    with zipfile.ZipFile(data) as inner:
        members = inner.namelist()
        if len(members) != 1:
            msg = f"{shard} holds {len(members)} files, expected 1"
            raise ReceitaFormatError(msg)
        with inner.open(members[0]) as stream:
            text = io.TextIOWrapper(stream, encoding=ENCODING, newline="")
            for number, row in enumerate(csv.reader(text, delimiter=DELIMITER), 1):
                if len(row) != len(columns):
                    msg = (
                        f"{shard} row {number} has {len(row)} columns, "
                        f"expected {len(columns)}"
                    )
                    raise ReceitaFormatError(msg)
                yield {
                    name: (value if value != "" else None)
                    for name, value in zip(columns, row, strict=True)
                }
