"""Run two lake operations in an order the test chooses.

``Interleaved(lake)`` wraps a lake. ``at(point, action)`` runs ``action`` the
first time the wrapped lake reaches ``point``, a named moment such as "just
before the first publication record is written". The wrapped operation waits
while ``action`` runs, so the interleaving is the same on every run: no thread,
no sleep, no timing.

Hooks run once, in the order they were added, and are removed before they run,
so ``action`` may call the same wrapper (a publish inside a publish) without
triggering itself. ``assert_all_fired`` fails the test when a point was never
reached, which keeps a race test from passing without racing.

Keys are matched without ``root``, the key prefix the lake objects live under.
"""

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass
from typing import Literal, Protocol, cast

from foz_lake.history import BATCHES, STAGING
from foz_lake.silver import SILVER_PUBLISHED

Operation = Literal["put", "put_stream", "get", "list"]
Moment = Literal["before", "after"]


class Store(Protocol):
    """The lake operations every interleaving needs."""

    def put_bytes(self, key: str, data: bytes) -> None: ...

    def get_bytes(self, key: str) -> bytes: ...

    def list(self, prefix: str) -> Sequence[str]: ...


class StreamStore(Protocol):
    """A lake that also writes a stream of chunks."""

    def put_stream(self, key: str, chunks: Iterator[bytes]) -> None: ...


@dataclass(frozen=True)
class Point:
    """A moment of one lake operation on keys under ``prefix``."""

    name: str
    operation: Operation
    prefix: str
    moment: Moment = "before"


BEFORE_RECORD = Point("before the publication record", "put", SILVER_PUBLISHED)
AFTER_RECORD = Point("after the publication record", "put", SILVER_PUBLISHED, "after")
BEFORE_STAGING = Point("before the staging file", "put_stream", STAGING)
AFTER_STAGING = Point("after the staging file", "put_stream", STAGING, "after")
BEFORE_BATCH_RECORD = Point("before the batch record", "put", BATCHES)
AFTER_BATCH_RECORD = Point("after the batch record", "put", BATCHES, "after")


class Interleaved[T: Store]:
    """A lake that runs a test's action when an operation reaches a point."""

    def __init__(self, inner: T, root: str = "") -> None:
        self.inner = inner
        self.root = root
        self.fired: list[str] = []
        self._waiting: list[tuple[Point, Callable[[], object]]] = []

    def at(self, point: Point, action: Callable[[], object]) -> None:
        """Run ``action`` once, the first time the lake reaches ``point``."""
        self._waiting.append((point, action))

    def assert_all_fired(self) -> None:
        """Fail unless every point added with ``at`` was reached."""
        never = [point.name for point, _ in self._waiting]
        assert not never, f"never reached: {never}"

    def _reach(self, operation: Operation, key: str, moment: Moment) -> None:
        relative = key.removeprefix(self.root)
        for index, (point, action) in enumerate(self._waiting):
            if (
                point.operation == operation
                and point.moment == moment
                and relative.startswith(point.prefix)
            ):
                del self._waiting[index]
                self.fired.append(point.name)
                action()
                return

    def put_bytes(self, key: str, data: bytes) -> None:
        """Write data at key, running the hooks around the write."""
        self._reach("put", key, "before")
        self.inner.put_bytes(key, data)
        self._reach("put", key, "after")

    def put_stream(self, key: str, chunks: Iterator[bytes]) -> None:
        """Write the chunks at key, running the hooks around the write."""
        self._reach("put_stream", key, "before")
        cast("StreamStore", self.inner).put_stream(key, chunks)
        self._reach("put_stream", key, "after")

    def get_bytes(self, key: str) -> bytes:
        """Return the content at key, running the hooks around the read."""
        self._reach("get", key, "before")
        data = self.inner.get_bytes(key)
        self._reach("get", key, "after")
        return data

    def list(self, prefix: str) -> Sequence[str]:
        """Return the keys under prefix, running the hooks around the listing."""
        self._reach("list", prefix, "before")
        keys = self.inner.list(prefix)
        self._reach("list", prefix, "after")
        return keys
