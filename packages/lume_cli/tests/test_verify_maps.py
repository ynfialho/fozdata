"""Tests for reading feature maps: schema, samples and file:line errors."""

from pathlib import Path

import pytest
from lume_cli.verify.loader import (
    FeatureMapError,
    discover,
    expand,
    load_maps,
    load_samples,
)
from lume_cli.verify.schema import (
    ApiRouteItem,
    BronzeTableItem,
    PageItem,
    SourceDatasetItem,
)

REPO = Path(__file__).resolve().parents[3]
FAKE_MAP = REPO / "features" / "fake.yaml"
EXPECTED_PROBLEMS = 6


def write(folder: Path, name: str, text: str) -> Path:
    path = folder / name
    path.write_text(text, encoding="utf-8")
    return path


def problems(paths: list[Path]) -> list[str]:
    with pytest.raises(FeatureMapError) as caught:
        load_maps(paths)
    return [str(problem) for problem in caught.value.problems]


def test_fake_map_has_one_item_of_every_kind() -> None:
    items = load_maps([FAKE_MAP])
    kinds = {type(located.item) for located in items}
    assert kinds == {SourceDatasetItem, BronzeTableItem, ApiRouteItem, PageItem}
    first = items[0]
    assert first.item.id == "source.fake.rows"
    assert first.where.endswith("fake.yaml:4")


def test_source_dataset_item_parses_its_command_and_expectations() -> None:
    located = load_maps([FAKE_MAP])[0]
    item = located.item
    assert isinstance(item, SourceDatasetItem)
    assert item.argv[:3] == ("ingest", "fake", "rows")
    assert item.expect.unique == (("id", "day"),)
    assert item.expect.not_null == ("id", "day")


def test_bronze_item_accepts_one_command_or_a_list(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "map.yaml",
        "- id: bronze.a\n  kind: bronze_table\n  source: a\n  dataset: b\n"
        "  run: lume load a b --since 2026-11-03\n",
    )
    (located,) = load_maps([path])
    assert isinstance(located.item, BronzeTableItem)
    assert located.item.commands == [("load", "a", "b", "--since", "2026-11-03")]
    assert located.item.expect.min_records == 1


def test_default_discovery_skips_samples_and_test_maps(tmp_path: Path) -> None:
    for name in ("fake.yaml", "samples.yaml", "real.yaml", "notes.txt"):
        write(tmp_path, name, "[]\n")
    assert [path.name for path in discover(tmp_path)] == ["real.yaml"]
    shipped = {path.name for path in discover(REPO / "features")}
    assert not shipped & {"fake.yaml", "samples.yaml"}
    assert "pncp.yaml" in shipped


def test_expand_reads_files_as_given_and_folders_by_default(tmp_path: Path) -> None:
    fake = write(tmp_path, "fake.yaml", "[]\n")
    real = write(tmp_path, "real.yaml", "[]\n")
    assert expand([tmp_path, fake, real]) == [real, fake]


def test_invalid_yaml_points_at_the_line(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "broken.yaml",
        "- id: source.a.b\n  kind: source_dataset\n  run: [unclosed\n",
    )
    (message,) = problems([path])
    assert message.startswith(f"{path}:4: invalid YAML")


def test_unknown_expect_key_points_at_its_line(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "typo.yaml",
        "- id: source.a.b\n"
        "  kind: source_dataset\n"
        "  run: lume ingest a b --since 2026-11-03\n"
        "  expect:\n"
        "    min_records: 1\n"
        "    min_recrods: 2\n",
    )
    assert problems([path]) == [f"{path}:6: expect.min_recrods: unknown key"]


def test_every_problem_is_listed_with_its_line(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "bad.yaml",
        "- id: source.a.b\n"
        "  kind: source_dataset\n"
        "  run: lume load a b --since 2026-11-03\n"
        "- id: Bad Id\n"
        "  kind: page\n"
        "  url: /x\n"
        "- id: x\n"
        "  kind: widget\n"
        "- id: source.a.c\n"
        "  kind: source_dataset\n"
        "  run: lume ingest a --since 2026-11-03\n"
        "  expect: {min_records: -1, unique: [[]]}\n",
    )
    found = problems([path])
    assert found[0].startswith(f"{path}:3: run: Value error, must be a 'lume ingest'")
    assert found[1].startswith(f"{path}:4: id: String should match pattern")
    assert found[2].startswith(f"{path}:7: Input tag 'widget' found using 'kind'")
    assert found[3].startswith(f"{path}:11: run: Value error, must name one dataset")
    assert found[4].startswith(f"{path}:12: expect.min_records: Input should be")
    assert found[5].startswith(f"{path}:12: expect.unique: Value error, a unique key")
    assert len(found) == len(set(found)) == EXPECTED_PROBLEMS


def test_a_map_must_be_a_list(tmp_path: Path) -> None:
    path = write(tmp_path, "dict.yaml", "\nid: x\n")
    assert problems([path]) == [f"{path}:2: a feature map must be a list of items"]


def test_empty_map_has_no_items(tmp_path: Path) -> None:
    assert load_maps([write(tmp_path, "empty.yaml", "")]) == []


def test_duplicate_keys_and_ids_are_errors(tmp_path: Path) -> None:
    item = "- id: web.a\n  kind: page\n  url: /a\n"
    first = write(tmp_path, "a.yaml", item)
    second = write(tmp_path, "b.yaml", item + "  url: /b\n")
    found = problems([first, second])
    assert found == [f"{second}:4: duplicate key 'url'"]
    third = write(tmp_path, "c.yaml", item)
    assert problems([first, third]) == [
        f"{third}:1: duplicate id 'web.a', first at {first}:1"
    ]


def test_samples_fill_placeholders(tmp_path: Path) -> None:
    write(tmp_path, "samples.yaml", "day: 2026-11-03\nsupplier: '0001'\n")
    path = write(
        tmp_path,
        "map.yaml",
        "- id: web.supplier\n  kind: page\n  url: /fornecedor/{sample.supplier}\n"
        "- id: source.a.b\n  kind: source_dataset\n"
        "  run: lume ingest a b --since {sample.day}\n",
    )
    page, source = (located.item for located in load_maps([path]))
    assert isinstance(page, PageItem)
    assert page.url == "/fornecedor/0001"
    assert isinstance(source, SourceDatasetItem)
    assert source.argv[-1] == "2026-11-03"


def test_samples_keep_the_text_as_written(tmp_path: Path) -> None:
    write(tmp_path, "samples.yaml", "cnpj: 00012345\nflag: yes\nratio: 1.50\n")
    assert load_samples(tmp_path / "samples.yaml") == {
        "cnpj": "00012345",
        "flag": "yes",
        "ratio": "1.50",
    }


def test_api_request_must_be_one_method_and_path(tmp_path: Path) -> None:
    item = "- id: api.a\n  kind: api_route\n  request: {request}\n"
    good = write(tmp_path, "good.yaml", item.format(request="GET /v1/x?limit=10"))
    assert len(load_maps([good])) == 1
    for name, request in (("trailing.yaml", "'GET /x junk'"), ("lead.yaml", "x GET /")):
        bad = write(tmp_path, name, item.format(request=request))
        assert problems([bad])[0].startswith(f"{bad}:3: request: String should")


def test_unknown_sample_points_at_its_line(tmp_path: Path) -> None:
    write(tmp_path, "samples.yaml", "day: 2026-11-03\n")
    path = write(
        tmp_path, "map.yaml", "- id: web.a\n  kind: page\n  url: /{sample.nope}\n"
    )
    assert problems([path]) == [
        f"{path}:3: unknown sample 'nope' in samples.yaml (known: day)"
    ]


def test_missing_samples_file_means_no_samples(tmp_path: Path) -> None:
    assert load_samples(tmp_path / "samples.yaml") == {}
    committed = load_samples(REPO / "features" / "samples.yaml")
    assert {"supplier_cnpj", "buyer_cnpj"} <= committed.keys()


@pytest.mark.parametrize(
    ("text", "line", "message"),
    [
        ("- a\n", 1, "samples must be a mapping"),
        ("a: [1]\n", 1, "each sample must map a name to a single value"),
        ("a: 1\na: 2\n", 2, "duplicate key 'a'"),
        ("a: [\n", 2, "invalid YAML"),
    ],
)
def test_invalid_samples_point_at_the_line(
    tmp_path: Path, text: str, line: int, message: str
) -> None:
    samples = write(tmp_path, "samples.yaml", text)
    path = write(tmp_path, "map.yaml", "[]\n")
    found = problems([path])
    assert found[0].startswith(f"{samples}:{line}: {message}")
