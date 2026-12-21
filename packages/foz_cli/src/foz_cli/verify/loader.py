"""Read feature maps and samples, reporting every problem as ``file:line``.

A feature map is a YAML list of items. ``{sample.<name>}`` in any string is
replaced by ``<name>`` from ``samples.yaml`` in the same folder before the
items are validated.

By default every ``*.yaml`` of the features folder is a map, except
``samples.yaml`` and the test-only maps in ``TEST_MAPS``, whose sources are
registered only by the test suite. Pass a test map explicitly to read it.
"""

import re
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import yaml
from foz_common.errors import FozError
from pydantic import TypeAdapter, ValidationError
from pydantic_core import ErrorDetails
from yaml.nodes import MappingNode, Node, ScalarNode, SequenceNode

from foz_cli.verify.schema import KINDS, Item

SAMPLES_FILE = "samples.yaml"
TEST_MAPS = frozenset({"fake.yaml"})
MAP_SUFFIX = ".yaml"
STRING_TAG = "tag:yaml.org,2002:str"
_PLACEHOLDER = re.compile(r"\{sample\.([A-Za-z0-9_]+)\}")
_ITEM = TypeAdapter[Item](Item)


@dataclass(frozen=True)
class Problem:
    """One error in a feature map or samples file."""

    file: Path
    line: int
    message: str

    def __str__(self) -> str:
        """Return ``file:line: message``."""
        return f"{display(self.file)}:{self.line}: {self.message}"


class FeatureMapError(FozError):
    """Raised with every problem found in the feature maps that were read."""

    def __init__(self, problems: Sequence[Problem]) -> None:
        """Keep ``problems`` and list one per line in the message."""
        self.problems = tuple(problems)
        super().__init__("\n".join(str(problem) for problem in self.problems))


@dataclass(frozen=True)
class LocatedItem:
    """A validated item and where it is written."""

    item: Item
    file: Path
    line: int

    @property
    def where(self) -> str:
        """Return ``file:line`` of the item."""
        return f"{display(self.file)}:{self.line}"


def display(path: Path) -> str:
    """Return path relative to the working folder when it is inside it."""
    try:
        return str(path.resolve().relative_to(Path.cwd().resolve()))
    except ValueError:
        return str(path)


def discover(folder: Path) -> list[Path]:
    """Return the default feature maps of a folder, sorted by name."""
    skipped = {SAMPLES_FILE, *TEST_MAPS}
    return sorted(
        path
        for path in folder.glob(f"*{MAP_SUFFIX}")
        if path.is_file() and path.name not in skipped
    )


def expand(paths: Iterable[Path]) -> list[Path]:
    """Return the maps named by files and folders given on the command line.

    A folder contributes its default maps; a file is read as it is.
    """
    found: list[Path] = []
    for path in paths:
        found.extend(discover(path) if path.is_dir() else [path])
    return list(dict.fromkeys(found))


def _compose(path: Path) -> Node | None:
    try:
        return yaml.compose(path.read_text(encoding="utf-8"), Loader=yaml.SafeLoader)
    except yaml.MarkedYAMLError as error:
        mark = error.problem_mark or error.context_mark
        line = 1 if mark is None else mark.line + 1
        problem = error.problem or str(error)
        raise FeatureMapError(
            [Problem(path, line, f"invalid YAML: {problem}")]
        ) from error


def _construct(node: Node) -> Any:
    loader = yaml.SafeLoader("")
    try:
        return cast("Any", loader).construct_document(node)
    finally:
        loader.dispose()


def _line(node: Node) -> int:
    return node.start_mark.line + 1


def _walk(node: Node) -> Iterator[Node]:
    yield node
    if isinstance(node, MappingNode):
        for key, value in node.value:
            yield from _walk(key)
            yield from _walk(value)
    elif isinstance(node, SequenceNode):
        for child in node.value:
            yield from _walk(child)


def _duplicate_keys(path: Path, root: Node) -> list[Problem]:
    problems: list[Problem] = []
    for node in _walk(root):
        if not isinstance(node, MappingNode):
            continue
        seen: set[str] = set()
        for key, _ in node.value:
            if not isinstance(key, ScalarNode):
                continue
            if key.value in seen:
                problems.append(
                    Problem(path, _line(key), f"duplicate key {key.value!r}")
                )
            seen.add(key.value)
    return problems


def _substitute(path: Path, root: Node, samples: dict[str, str]) -> list[Problem]:
    problems: list[Problem] = []

    def replace(match: re.Match[str], node: ScalarNode) -> str:
        name = match.group(1)
        if name in samples:
            return samples[name]
        known = ", ".join(sorted(samples)) or "none"
        message = f"unknown sample {name!r} in {SAMPLES_FILE} (known: {known})"
        problems.append(Problem(path, _line(node), message))
        return match.group(0)

    for node in _walk(root):
        if isinstance(node, ScalarNode) and node.tag == STRING_TAG:
            node.value = _PLACEHOLDER.sub(lambda m, n=node: replace(m, n), node.value)
    return problems


def load_samples(path: Path) -> dict[str, str]:
    """Return the samples of a ``samples.yaml``, or nothing when it is missing.

    Samples are a flat mapping of names to scalars. Each value is kept as
    written, so ``00012345`` and ``yes`` stay text instead of a number or a
    boolean.
    """
    if not path.is_file():
        return {}
    root = _compose(path)
    if root is None:
        return {}
    problems = _duplicate_keys(path, root)
    if not isinstance(root, MappingNode):
        problems.append(Problem(path, _line(root), "samples must be a mapping"))
        raise FeatureMapError(problems)
    samples: dict[str, str] = {}
    for key, value in root.value:
        if not isinstance(key, ScalarNode) or not isinstance(value, ScalarNode):
            message = "each sample must map a name to a single value"
            problems.append(Problem(path, _line(key), message))
            continue
        samples[str(key.value)] = str(value.value)
    if problems:
        raise FeatureMapError(problems)
    return samples


def _node_line(item: Node, loc: tuple[int | str, ...]) -> int:
    node = item
    line = _line(item)
    for part in loc:
        if isinstance(node, MappingNode) and isinstance(part, str):
            for key, value in node.value:
                if isinstance(key, ScalarNode) and key.value == part:
                    node, line = value, _line(key)
                    break
        elif (
            isinstance(node, SequenceNode)
            and isinstance(part, int)
            and 0 <= part < len(node.value)
        ):
            node = node.value[part]
            line = _line(node)
    return line


def _error_message(error: ErrorDetails) -> str:
    path = ".".join(str(part) for part in error["loc"] if part not in KINDS)
    message = error["msg"]
    if error["type"] == "extra_forbidden":
        message = "unknown key"
    return f"{path}: {message}" if path else message


def _items(path: Path, root: Node) -> tuple[list[LocatedItem], list[Problem]]:
    if not isinstance(root, SequenceNode):
        return [], [Problem(path, _line(root), "a feature map must be a list of items")]
    data = _construct(root)
    items: list[LocatedItem] = []
    problems: list[Problem] = []
    for node, raw in zip(root.value, data, strict=True):
        try:
            item = _ITEM.validate_python(raw)
        except ValidationError as error:
            problems.extend(
                Problem(path, _node_line(node, detail["loc"]), _error_message(detail))
                for detail in error.errors(include_url=False)
            )
        else:
            items.append(LocatedItem(item, path, _line(node)))
    return items, problems


def load_map(path: Path, samples: dict[str, str]) -> list[LocatedItem]:
    """Return the validated items of one feature map.

    Raises FeatureMapError listing every problem with its line.
    """
    root = _compose(path)
    if root is None:
        return []
    problems = _duplicate_keys(path, root)
    problems += _substitute(path, root, samples)
    items, invalid = _items(path, root)
    problems += invalid
    if problems:
        raise FeatureMapError(problems)
    return items


def load_maps(paths: Sequence[Path]) -> list[LocatedItem]:
    """Return the items of every map, with samples from each map's folder.

    Raises FeatureMapError with the problems of every map, including ids
    written more than once.
    """
    problems: list[Problem] = []
    items: list[LocatedItem] = []
    samples: dict[Path, dict[str, str]] = {}
    for path in paths:
        folder = path.parent
        try:
            if folder not in samples:
                samples[folder] = load_samples(folder / SAMPLES_FILE)
            items.extend(load_map(path, samples[folder]))
        except FeatureMapError as error:
            problems.extend(error.problems)
    first: dict[str, LocatedItem] = {}
    for located in items:
        earlier = first.setdefault(located.item.id, located)
        if earlier is not located:
            message = f"duplicate id {located.item.id!r}, first at {earlier.where}"
            problems.append(Problem(located.file, located.line, message))
    if problems:
        raise FeatureMapError(list(dict.fromkeys(problems)))
    return items
