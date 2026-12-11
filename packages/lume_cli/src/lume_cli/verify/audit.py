"""Check a stream of records against a RecordExpect, one record at a time.

Only the values of ``unique`` keys are kept in memory, never whole records.
A missing field counts as null, both for ``not_null`` and inside unique keys.
"""

import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from lume_cli.verify.schema import RecordExpect, unique_fields


def key_label(fields: tuple[str, ...]) -> str:
    """Return ``a`` for one field and ``(a, b)`` for a composite key."""
    return fields[0] if len(fields) == 1 else f"({', '.join(fields)})"


def is_null(record: dict[str, Any], name: str) -> bool:
    """Return whether a field is missing or null."""
    return record.get(name) is None


@dataclass
class _Duplicates:
    count: int = 0
    example: str | None = None


@dataclass
class _Nulls:
    count: int = 0
    first_record: int | None = None


@dataclass
class RecordAudit:
    """Counts records, repeated unique keys and null fields."""

    expect: RecordExpect
    count: int = 0
    seen: dict[tuple[str, ...], set[str]] = field(
        default_factory=dict[tuple[str, ...], set[str]]
    )
    duplicates: dict[tuple[str, ...], _Duplicates] = field(
        default_factory=dict[tuple[str, ...], _Duplicates]
    )
    nulls: dict[str, _Nulls] = field(default_factory=dict[str, _Nulls])

    def __post_init__(self) -> None:
        """Start empty counters for every expected key and field."""
        for spec in self.expect.unique:
            fields = unique_fields(spec)
            self.seen[fields] = set()
            self.duplicates[fields] = _Duplicates()
        for name in self.expect.not_null:
            self.nulls[name] = _Nulls()

    def add_all(self, records: Iterable[dict[str, Any]]) -> None:
        """Audit every record."""
        for record in records:
            self.add(record)

    def add(self, record: dict[str, Any]) -> None:
        """Audit one record."""
        self.count += 1
        for fields, seen in self.seen.items():
            values = [record.get(name) for name in fields]
            key = json.dumps(values, sort_keys=True, default=str)
            if key in seen:
                duplicate = self.duplicates[fields]
                duplicate.count += 1
                duplicate.example = duplicate.example or key
            seen.add(key)
        for name, nulls in self.nulls.items():
            if is_null(record, name):
                nulls.count += 1
                if nulls.first_record is None:
                    nulls.first_record = self.count

    def reasons(self, scope: str) -> list[str]:
        """Return why the audited records miss the expectation, if they do."""
        found = record_count_reasons(self.expect, self.count, scope)
        for fields, duplicate in self.duplicates.items():
            if duplicate.count:
                found.append(
                    f"unique {key_label(fields)}: {duplicate.count} repeated "
                    f"record(s), e.g. {duplicate.example} ({scope})"
                )
        for name, nulls in self.nulls.items():
            if nulls.count:
                found.append(
                    f"not_null {name}: {nulls.count} record(s) missing or null, "
                    f"first is record {nulls.first_record} ({scope})"
                )
        return found


def record_count_reasons(expect: RecordExpect, count: int, scope: str) -> list[str]:
    """Return a reason when count is below ``min_records``."""
    if count >= expect.min_records:
        return []
    return [
        f"min_records: expected at least {expect.min_records}, got {count} ({scope})"
    ]
