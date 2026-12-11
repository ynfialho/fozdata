"""Registry tests: entry point discovery, validation and dependency order."""

from importlib.metadata import EntryPoint

import pytest
from fake_source import DerivedDataset, FakeSource, RowsDataset
from lume_ingest.registry import (
    ENTRY_POINT_GROUP,
    RegistryError,
    load_registry,
    load_sources,
    ordered_datasets,
    validate_source,
)


def point(name: str, value: str = "fake_source:source") -> EntryPoint:
    return EntryPoint(name=name, value=value, group=ENTRY_POINT_GROUP)


def test_loads_the_fake_source_through_an_entry_point() -> None:
    sources = load_sources([point("fake")])
    assert list(sources) == ["fake"]
    assert [d.name for d in sources["fake"].datasets] == ["doubled", "rows", "files"]


def test_default_discovery_reads_the_entry_point_group(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    groups: list[str] = []

    def installed(group: str) -> list[EntryPoint]:
        groups.append(group)
        return [point("fake")]

    monkeypatch.setattr("lume_ingest.registry.entry_points", installed)
    assert list(load_sources()) == ["fake"]
    assert groups == [ENTRY_POINT_GROUP]


def test_entry_point_name_must_match_the_source() -> None:
    with pytest.raises(RegistryError, match="loads source"):
        load_sources([point("other")])


def test_a_source_cannot_register_twice() -> None:
    with pytest.raises(RegistryError, match="twice"):
        load_sources([point("fake"), point("fake")])


@pytest.mark.parametrize(
    ("source", "message"),
    [
        (FakeSource("Bad", ()), "source name"),
        (FakeSource("fake", (RowsDataset("Rows"),)), "dataset name"),
        (FakeSource("fake", (RowsDataset("a"), RowsDataset("a"))), "repeats"),
        (FakeSource("fake", (RowsDataset("a", schema_version=0),)), "schema_version"),
        (FakeSource("fake", (RowsDataset("a", lookback_days=-1),)), "lookback_days"),
        (FakeSource("fake", (DerivedDataset("a", upstream_name="b"),)), "unknown"),
        (
            FakeSource(
                "fake",
                (
                    DerivedDataset("a", upstream_name="b"),
                    DerivedDataset("b", upstream_name="a"),
                ),
            ),
            "cycle",
        ),
    ],
)
def test_validation_rejects_broken_sources(source: FakeSource, message: str) -> None:
    with pytest.raises(RegistryError, match=message):
        validate_source(source)


def test_upstreams_come_first() -> None:
    source = FakeSource(
        "fake",
        (
            DerivedDataset("c", upstream_name="b"),
            DerivedDataset("b", upstream_name="a"),
            RowsDataset("a"),
        ),
    )
    assert [d.name for d in ordered_datasets(source)] == ["a", "b", "c"]
    assert [d.name for d in ordered_datasets(source, ["c", "a"])] == ["a", "c"]


def test_unknown_selected_dataset_is_rejected() -> None:
    with pytest.raises(RegistryError, match="no datasets"):
        ordered_datasets(FakeSource("fake", (RowsDataset("a"),)), ["b"])


def test_unknown_upstream_is_rejected_when_ordering() -> None:
    source = FakeSource("fake", (DerivedDataset("a", upstream_name="b"),))
    with pytest.raises(RegistryError, match="no dataset 'b'"):
        ordered_datasets(source)


def test_registry_collects_broken_sources_without_hiding_others() -> None:
    registry = load_registry([point("fake"), point("ghost", "no_such_module:source")])
    assert list(registry.sources) == ["fake"]
    assert list(registry.broken) == ["ghost"]
    assert registry.broken["ghost"].startswith("ModuleNotFoundError")
    with pytest.raises(RegistryError, match="'ghost' is broken"):
        load_sources([point("fake"), point("ghost", "no_such_module:source")])
