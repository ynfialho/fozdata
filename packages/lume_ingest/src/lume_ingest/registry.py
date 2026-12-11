"""Source discovery through the ``lumescope.sources`` entry point group.

Nothing in the core names a source: each source package declares
``[project.entry-points."lumescope.sources"] <name> = "<module>:source"``.
"""

import re
from collections.abc import Iterable, Mapping, Sequence
from importlib.metadata import EntryPoint, entry_points

from lume_ingest.contract import Dataset, Source

ENTRY_POINT_GROUP = "lumescope.sources"
_NAME = re.compile(r"[a-z][a-z0-9_]*")


class RegistryError(Exception):
    """Raised when a registered source breaks the contract."""


def load_sources(points: Iterable[EntryPoint] | None = None) -> dict[str, Source]:
    """Load and validate every registered source, keyed by name.

    ``points`` defaults to the installed ``lumescope.sources`` entry points.
    """
    found = entry_points(group=ENTRY_POINT_GROUP) if points is None else points
    sources: dict[str, Source] = {}
    for point in sorted(found, key=lambda item: item.name):
        source: Source = point.load()
        if source.name != point.name:
            msg = f"entry point {point.name!r} loads source {source.name!r}"
            raise RegistryError(msg)
        if source.name in sources:
            msg = f"source {source.name!r} is registered twice"
            raise RegistryError(msg)
        validate_source(source)
        sources[source.name] = source
    return sources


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
