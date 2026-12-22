"""Allowed by lake-release-writes: other keys, and release writes through release."""

from foz_lake import release
from foz_lake.history import staging_key
from foz_lake.silver import published_key


class Publisher:
    def __init__(self, lake: object) -> None:
        self._lake = lake

    def stage(self, dataset: str, batch_id: str, data: bytes) -> None:
        self._lake.put_bytes(staging_key(dataset, batch_id), data)
        self._lake.put_stream(f"state/{batch_id}.json", [data])

    def publish(self, publish_id: str, data: bytes) -> None:
        release.put_publication(self._lake, published_key(publish_id), data)
