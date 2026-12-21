"""Source discovery through the ``fozdata.sources`` entry point group.

Nothing in the core names a source: each source package declares
``[project.entry-points."fozdata.sources"] <name> = "<module>:source"``.
"""

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from importlib.metadata import EntryPoint, entry_points

from foz_common.errors import FozError

from foz_ingest.contract import Dataset, Source

ENTRY_POINT_GROUP = "fozdata.sources"
_NAME = re.compile(r"[a-z][a-z0-9_]*")


class RegistryError(FozError):
    """Raised when a registered source breaks the contract."""


@dataclass(frozen=True)
class Registry:
    """Sources that loaded and validated, and why the others did not."""

    sources: dict[str, Source] = field(default_factory=dict[str, Source])
    broken: dict[str, str] = field(default_factory=dict[str, str])


def load_registry(points: Iterable[EntryPoint] | None = None) -> Registry:
    """Load every registered source, collecting failures instead of raising.

    ``points`` defaults to the installed ``fozdata.sources`` entry points. A
    source that cannot be imported or breaks the contract lands in ``broken``
    under its entry point name, with the reason, so one broken package does
    not hide the others.
    """
    found = entry_points(group=ENTRY_POINT_GROUP) if points is None else points
    registry = Registry()
    for point in sorted(found, key=lambda item: item.name):
        try:
            source = _load(point, registry.sources)
        except Exception as error:
            registry.broken[point.name] = f"{type(error).__name__}: {error}"
        else:
            registry.sources[source.name] = source
    return registry


def load_sources(points: Iterable[EntryPoint] | None = None) -> dict[str, Source]:
    """Load and validate every registered source, keyed by name.

    Raises RegistryError naming the first broken source.
    """
    registry = load_registry(points)
    for name, reason in registry.broken.items():
        msg = f"source {name!r} is broken: {reason}"
        raise RegistryError(msg)
    return registry.sources


def _load(point: EntryPoint, loaded: Mapping[str, Source]) -> Source:
    source: Source = point.load()
    if source.name != point.name:
        msg = f"entry point {point.name!r} loads source {source.name!r}"
        raise RegistryError(msg)
    if source.name in loaded:
        msg = f"source {source.name!r} is registered twice"
        raise RegistryError(msg)
    validate_source(source)
    return source


def validate_source(source: Source) -> None:
    """Check names, uniqueness, schema versions and dependencies of a source."""
    if not _NAME.fullmatch(source.name):
        msg = f"source name must be snake_case, got {source.name!r}"
        raise RegistryError(msg)
    names = [dataset.name for dataset in source.datasets]
    if len(set(names)) != len(names):
        msg = f"source {source.name!r} repeats a dataset name"
        raise RegistryError(msg)
    for dataset in source.datasets:
        _validate_dataset(source.name, dataset, set(names))
    ordered_datasets(source)


def _validate_dataset(source: str, dataset: Dataset, names: set[str]) -> None:
    label = f"{source}.{dataset.name}"
    if not _NAME.fullmatch(dataset.name):
        msg = f"dataset name must be snake_case, got {label!r}"
        raise RegistryError(msg)
    if dataset.schema_version < 1:
        msg = f"{label}: schema_version must be positive"
        raise RegistryError(msg)
    if dataset.lookback_days < 0:
        msg = f"{label}: lookback_days must not be negative"
        raise RegistryError(msg)
    unknown = sorted(set(dataset.depends_on) - names)
    if unknown:
        msg = f"{label} depends on unknown datasets {unknown}"
        raise RegistryError(msg)


def ordered_datasets(
    source: Source, selected: Sequence[str] | None = None
) -> list[Dataset]:
    """Return datasets so every upstream precedes its dependents.

    With ``selected``, only those datasets are returned, still in dependency
    order; their upstreams are not added. Raises RegistryError on unknown
    names and on dependency cycles.
    """
    by_name: Mapping[str, Dataset] = {d.name: d for d in source.datasets}
    wanted = list(by_name) if selected is None else list(dict.fromkeys(selected))
    unknown = [name for name in wanted if name not in by_name]
    if unknown:
        msg = f"source {source.name!r} has no datasets {unknown}"
        raise RegistryError(msg)
    order: list[str] = []
    visiting: set[str] = set()

    def visit(name: str) -> None:
        if name in order:
            return
        if name not in by_name:
            msg = f"source {source.name!r} has no dataset {name!r}"
            raise RegistryError(msg)
        if name in visiting:
            msg = f"source {source.name!r} has a dependency cycle at {name!r}"
            raise RegistryError(msg)
        visiting.add(name)
        for upstream in by_name[name].depends_on:
            visit(upstream)
        visiting.discard(name)
        order.append(name)

    for name in by_name:
        visit(name)
    return [by_name[name] for name in order if name in wanted]
