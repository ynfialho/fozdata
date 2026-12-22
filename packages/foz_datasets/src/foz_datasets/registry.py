"""The gold dataset registry: what the API, exports and verify may serve.

``registry.yaml`` beside this module lists every gold dataset with its table,
keys, filters, fields, plan, sources and licence terms. Loading validates
each entry against the rules of the canonical model, so a broken registry
fails at startup instead of serving a wrong table.

An ``internal`` dataset is published to Postgres as a whole table for the
platform's own routes and is left out of every listing: iterating, ``names``
and ``get`` see only public datasets unless ``with_internal`` asked for all.
"""

import re
from collections.abc import Iterator, Sequence
from datetime import date, datetime, tzinfo
from importlib import resources
from pathlib import Path
from typing import Any, Literal, Self, cast

import yaml
from foz_common.clock import local_date
from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

GOLD_SCHEMA = "gold"
CURSOR_COLUMNS = ("updated_at", "row_id")
TOMBSTONE_COLUMN = "deleted_at"
SYNC_COLUMNS = (*CURSOR_COLUMNS, TOMBSTONE_COLUMN)
ORIGIN_COLUMNS = ("source_name", "source_record_id", "run_id")
REGISTRY_FILE = "registry.yaml"
_NAME = re.compile(r"[a-z][a-z0-9_]*")
_TEMPORAL_COLUMN = re.compile(r"[a-z][a-z0-9_]*_(at|date)")
DEFAULT_HOT_WINDOW_MONTHS = 12

Plan = Literal["free", "essential", "pro", "scale"]
EntityType = Literal["cnpj"]
Name = Field(pattern=_NAME.pattern)


class RegistryError(ValueError):
    """Raised when the registry file is missing, malformed or inconsistent."""


class EntityKey(BaseModel):
    """A column that links a dataset to an entity axis."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    type: EntityType
    column: str = Name


class HotWindow(BaseModel):
    """The recent slice of a time-based dataset that stays served and hot."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    column: str = Name
    months: int = Field(default=DEFAULT_HOT_WINDOW_MONTHS, gt=0)
    null_is_hot: bool

    @model_validator(mode="after")
    def _temporal(self) -> Self:
        if not _TEMPORAL_COLUMN.fullmatch(self.column):
            msg = f"hot_window column {self.column!r} is not a date or timestamp"
            raise ValueError(msg)
        return self

    def window_start(self, at: datetime, zone: tzinfo) -> date:
        """Return day 1 of the month ``months`` back from ``at`` in ``zone``."""
        on = local_date(at, zone)
        year, month_index = divmod(on.year * 12 + on.month - 1 - self.months, 12)
        return date(year, month_index + 1, 1)


class PrunedWith(BaseModel):
    """The dataset whose pruned rows take this dataset's rows with them."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dataset: str = Name
    columns: tuple[str, ...] = Field(min_length=1)


class DatasetSpec(BaseModel):
    """One gold dataset as the registry declares it."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    name: str = Name
    table: str
    primary_key: tuple[str, ...] = Field(min_length=1)
    entity_keys: tuple[EntityKey, ...] = ()
    filters: tuple[str, ...] = ()
    fields: tuple[str, ...] = Field(min_length=1)
    min_plan: Plan
    sources: tuple[str, ...] = Field(min_length=1)
    license: str = Field(min_length=1)
    attribution: str = Field(min_length=1)
    redistributable: bool
    hot_window: HotWindow | None = None
    pruned_with: PrunedWith | None = None
    internal: bool = False

    @model_validator(mode="before")
    @classmethod
    def _null_handling_declared(cls, data: Any) -> Any:
        entry = _as_mapping(data)
        declared = _as_mapping(entry.get("hot_window"))
        column = declared.get("column")
        if declared and "null_is_hot" not in declared and isinstance(column, str):
            msg = (
                "hot_window.null_is_hot is required: say whether rows with NULL "
                f"{column} stay hot (dataset {entry.get('name')!r}, column {column!r})"
            )
            raise ValueError(msg)
        return data

    @property
    def schema_name(self) -> str:
        """Return the schema of the dataset's table."""
        return self.table.split(".", 1)[0]

    @property
    def table_name(self) -> str:
        """Return the dataset's table without its schema."""
        return self.table.split(".", 1)[1]

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.table != f"{GOLD_SCHEMA}.{self.name}":
            msg = f"table must be {GOLD_SCHEMA}.{self.name}, got {self.table!r}"
            raise ValueError(msg)
        _check_unique("fields", self.fields)
        for column in self.fields:
            if not _NAME.fullmatch(column):
                msg = f"field {column!r} is not snake_case"
                raise ValueError(msg)
        missing_origin = [c for c in ORIGIN_COLUMNS if c not in self.fields]
        if missing_origin:
            msg = f"fields lack the origin columns {missing_origin}"
            raise ValueError(msg)
        reserved = [c for c in SYNC_COLUMNS if c in self.fields]
        if reserved:
            msg = f"fields must not list the sync columns {reserved}"
            raise ValueError(msg)
        for label, columns in (
            ("primary_key", self.primary_key),
            ("filters", self.filters),
            ("entity_keys", tuple(key.column for key in self.entity_keys)),
        ):
            _check_unique(label, columns)
            unknown = [c for c in columns if c not in self.fields]
            if unknown:
                msg = f"{label} names columns that are not fields: {unknown}"
                raise ValueError(msg)
        _check_unique("sources", self.sources)
        if self.hot_window is not None and self.hot_window.column not in self.fields:
            msg = f"hot_window column {self.hot_window.column!r} is not a field"
            raise ValueError(msg)
        if self.internal and (self.hot_window is not None or self.redistributable):
            msg = (
                "an internal dataset is published whole and never leaves as files: "
                "drop hot_window and set redistributable to false"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _pruned_with_parent(self) -> Self:
        parent = self.pruned_with
        if parent is None:
            return self
        if self.hot_window is not None:
            msg = (
                "pruned_with and hot_window are exclusive: a dataset pruned with "
                "its parent has no window of its own"
            )
            raise ValueError(msg)
        if parent.dataset == self.name:
            msg = "pruned_with must name another dataset"
            raise ValueError(msg)
        _check_unique("pruned_with.columns", parent.columns)
        unknown = [c for c in parent.columns if c not in self.fields]
        if unknown:
            msg = f"pruned_with.columns names columns that are not fields: {unknown}"
            raise ValueError(msg)
        return self


def _as_mapping(value: object) -> dict[str, Any]:
    if isinstance(value, dict):
        return cast("dict[str, Any]", value)
    return {}


def _check_unique(label: str, values: Sequence[str]) -> None:
    repeated = sorted({value for value in values if values.count(value) > 1})
    if repeated:
        msg = f"{label} repeats {repeated}"
        raise ValueError(msg)


class DatasetRegistry:
    """The validated gold datasets, by name, in file order.

    Internal datasets are hidden unless ``include_internal`` is set.
    """

    def __init__(
        self, datasets: Sequence[DatasetSpec], *, include_internal: bool = False
    ) -> None:
        """Index ``datasets`` by name, rejecting repeated names."""
        _check_names(datasets)
        _check_parents(datasets)
        self._every = tuple(datasets)
        self._datasets = {
            dataset.name: dataset
            for dataset in datasets
            if include_internal or not dataset.internal
        }

    def with_internal(self) -> "DatasetRegistry":
        """Return the same registry with its internal datasets listed too."""
        return DatasetRegistry(self._every, include_internal=True)

    def __iter__(self) -> Iterator[DatasetSpec]:
        """Iterate over the datasets in file order."""
        return iter(self._datasets.values())

    def __len__(self) -> int:
        """Return the number of datasets."""
        return len(self._datasets)

    def children_of(self, name: str) -> list[DatasetSpec]:
        """Return the datasets pruned together with ``name``, in file order."""
        return [
            dataset
            for dataset in self._every
            if dataset.pruned_with is not None and dataset.pruned_with.dataset == name
        ]

    def get(self, name: str) -> DatasetSpec:
        """Return the dataset called ``name``, raising KeyError if unknown."""
        return self._datasets[name]

    def names(self) -> list[str]:
        """Return the dataset names in file order."""
        return list(self._datasets)

    def redistributable(self) -> list[DatasetSpec]:
        """Return the datasets that snapshots and exports may include."""
        return [dataset for dataset in self if dataset.redistributable]


def _check_names(datasets: Sequence[DatasetSpec]) -> None:
    try:
        _check_unique("dataset names", [dataset.name for dataset in datasets])
    except ValueError as error:
        raise RegistryError(str(error)) from error


def _check_parents(datasets: Sequence[DatasetSpec]) -> None:
    by_name = {dataset.name: dataset for dataset in datasets}
    for child in datasets:
        link = child.pruned_with
        if link is None:
            continue
        parent = by_name.get(link.dataset)
        if parent is None:
            msg = f"{child.name} is pruned with {link.dataset!r}, which does not exist"
            raise RegistryError(msg)
        if parent.hot_window is None:
            msg = (
                f"{child.name} is pruned with {parent.name}, which has no "
                "hot_window to prune by"
            )
            raise RegistryError(msg)
        if set(link.columns) != set(parent.primary_key):
            msg = (
                f"{child.name} is pruned with {parent.name} on columns "
                f"{list(link.columns)}, which must be the primary key "
                f"{list(parent.primary_key)} of {parent.name}"
            )
            raise RegistryError(msg)


def parse_registry(text: str) -> DatasetRegistry:
    """Build a registry from YAML text, raising RegistryError when invalid."""
    try:
        document: Any = yaml.safe_load(text)
    except yaml.YAMLError as error:
        msg = f"registry is not valid YAML: {error}"
        raise RegistryError(msg) from error
    if not isinstance(document, list) or not document:
        msg = "registry must be a non-empty list of datasets"
        raise RegistryError(msg)
    datasets: list[DatasetSpec] = []
    entries = cast("list[Any]", document)
    for position, entry in enumerate(entries, start=1):
        try:
            datasets.append(DatasetSpec.model_validate(entry))
        except ValidationError as error:
            msg = f"registry entry {position} is invalid: {error}"
            raise RegistryError(msg) from error
    return DatasetRegistry(datasets)


def load_registry(path: Path | None = None) -> DatasetRegistry:
    """Load ``path``, or the registry.yaml shipped with this package."""
    if path is None:
        text = (
            resources.files("foz_datasets").joinpath(REGISTRY_FILE).read_text("utf-8")
        )
    else:
        text = path.read_text("utf-8")
    return parse_registry(text)
