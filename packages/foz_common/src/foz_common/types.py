"""Shared value types: validated CNPJ and lake partitions."""

import re
from dataclasses import dataclass
from datetime import date
from typing import Any, Self

from pydantic import GetCoreSchemaHandler
from pydantic_core import core_schema

CNPJ_LENGTH = 14
_BASE_WEIGHTS = (6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2)
_ZERO = ord("0")
_MODULUS = 11
_MIN_NONZERO_REMAINDER = 2
_NAME = re.compile(r"[a-z][a-z0-9_]*")
_PARTITION_KEY = re.compile(r"[0-9]{4}-[0-9]{2}(-[0-9]{2})?")
_CNPJ = re.compile(r"[0-9A-Z]{12}[0-9]{2}")


def _check_digit(digits: str, weights: tuple[int, ...]) -> int:
    total = sum(
        (ord(char) - _ZERO) * weight
        for char, weight in zip(digits, weights, strict=True)
    )
    remainder = total % _MODULUS
    return 0 if remainder < _MIN_NONZERO_REMAINDER else _MODULUS - remainder


class Cnpj(str):
    """A Brazilian company id: 12 digits or capitals, 2 check digits.

    Covers the numeric CNPJ and the alphanumeric one (IN RFB 2.229/2024).
    """

    __slots__ = ()

    def __new__(cls, value: str) -> Self:
        """Validate value and build the Cnpj, raising ValueError if invalid."""
        if len(value) != CNPJ_LENGTH or not _CNPJ.fullmatch(value):
            msg = "CNPJ must be 12 characters [0-9A-Z] followed by 2 digits"
            raise ValueError(msg)
        if len(set(value)) == 1:
            msg = "CNPJ cannot repeat a single character"
            raise ValueError(msg)
        first = _check_digit(value[:12], _BASE_WEIGHTS[1:])
        second = _check_digit(value[:12] + str(first), _BASE_WEIGHTS)
        if value[12:] != f"{first}{second}":
            msg = "CNPJ check digits do not match"
            raise ValueError(msg)
        return super().__new__(cls, value)

    @classmethod
    def from_masked(cls, value: str) -> Self:
        """Build a Cnpj from text such as 12.ABC.345/01DE-35, uppercasing it."""
        return cls(re.sub(r"[./-]", "", value.strip()).upper())

    @property
    def masked(self) -> str:
        """Return the NN.NNN.NNN/NNNN-NN presentation."""
        return f"{self[:2]}.{self[2:5]}.{self[5:8]}/{self[8:12]}-{self[12:]}"

    @classmethod
    def __get_pydantic_core_schema__(
        cls, source_type: Any, handler: GetCoreSchemaHandler
    ) -> core_schema.CoreSchema:
        return core_schema.no_info_after_validator_function(
            cls,
            core_schema.str_schema(),
            serialization=core_schema.to_string_ser_schema(),
        )


@dataclass(frozen=True)
class Partition:
    """One unit of ingestion: a source dataset slice by day or month."""

    source: str
    dataset: str
    key: str

    def __post_init__(self) -> None:
        """Reject names and keys that would break lake paths."""
        for label, value in (("source", self.source), ("dataset", self.dataset)):
            if not _NAME.fullmatch(value):
                msg = f"{label} must be snake_case, got {value!r}"
                raise ValueError(msg)
        if not _PARTITION_KEY.fullmatch(self.key):
            msg = f"partition key must be YYYY-MM-DD or YYYY-MM, got {self.key!r}"
            raise ValueError(msg)
        full = self.key if len(self.key) == len("YYYY-MM-DD") else f"{self.key}-01"
        try:
            date.fromisoformat(full)
        except ValueError as error:
            msg = f"partition key must be a real date, got {self.key!r}"
            raise ValueError(msg) from error
