"""The dataset catalog: the registry's structure without any rows.

Everything comes from the registry and from the column types of the gold
tables; nothing is written per dataset. A field's JSON type is the one its
values have in a response: integers are numbers without a fraction, floats are
numbers, booleans are booleans, an array stays an array, and everything else
(text, dates, timestamps and numerics, which are sent as strings to keep their
precision) is a string. A dataset whose table does not exist yet is marked
``available: false`` and its fields have no type.
"""

from collections.abc import Mapping, Sequence
from typing import Literal

from lume_datasets.registry import (
    SYNC_COLUMNS,
    DatasetRegistry,
    DatasetSpec,
    EntityType,
    Plan,
)
from pydantic import BaseModel

JsonType = Literal["string", "integer", "number", "boolean", "array"]
DEFAULT_TYPE: JsonType = "string"
_INTEGER_TYPES = frozenset({"smallint", "integer", "bigint"})
_FLOAT_TYPES = frozenset({"real", "double precision"})
_ARRAY = "ARRAY"
_BOOLEAN = "boolean"


class CatalogField(BaseModel):
    """A column a dataset returns, with its JSON type."""

    name: str
    type: JsonType | None


class CatalogEntityKey(BaseModel):
    """A column that links a dataset to an entity axis."""

    type: EntityType
    column: str


class CatalogDataset(BaseModel):
    """The structure of one dataset."""

    name: str
    primary_key: list[str]
    entity_keys: list[CatalogEntityKey]
    filters: list[str]
    available: bool
    fields: list[CatalogField]
    sync_fields: list[CatalogField]
    min_plan: Plan
    sources: list[str]
    license: str
    attribution: str
    redistributable: bool
    routes: list[str]


class Catalog(BaseModel):
    """Every dataset of the registry."""

    data: list[CatalogDataset]


def json_type(data_type: str | None) -> JsonType | None:
    """Return the JSON type of values of an SQL column type, None if unknown."""
    if data_type is None:
        return None
    if data_type in _INTEGER_TYPES:
        return "integer"
    if data_type in _FLOAT_TYPES:
        return "number"
    if data_type == _BOOLEAN:
        return "boolean"
    if data_type == _ARRAY:
        return "array"
    return DEFAULT_TYPE


def _fields(names: Sequence[str], types: Mapping[str, str]) -> list[CatalogField]:
    return [CatalogField(name=name, type=json_type(types.get(name))) for name in names]


def catalog_dataset(
    spec: DatasetSpec, types: Mapping[str, str], routes: Sequence[str]
) -> CatalogDataset:
    """Return the catalog entry of a dataset given its column types and routes."""
    return CatalogDataset(
        name=spec.name,
        primary_key=list(spec.primary_key),
        entity_keys=[
            CatalogEntityKey(type=key.type, column=key.column)
            for key in spec.entity_keys
        ],
        filters=list(spec.filters),
        available=bool(types),
        fields=_fields(spec.fields, types),
        sync_fields=_fields(SYNC_COLUMNS, types),
        min_plan=spec.min_plan,
        sources=list(spec.sources),
        license=spec.license,
        attribution=spec.attribution,
        redistributable=spec.redistributable,
        routes=list(routes),
    )


def build_catalog(
    registry: DatasetRegistry,
    types: Mapping[str, Mapping[str, str]],
    routes: Mapping[str, Sequence[str]],
) -> Catalog:
    """Return the catalog of ``registry``; ``types`` and ``routes`` are by dataset."""
    return Catalog(
        data=[
            catalog_dataset(spec, types.get(spec.name, {}), routes.get(spec.name, ()))
            for spec in registry
        ]
    )
