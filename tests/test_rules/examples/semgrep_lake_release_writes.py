"""Violates lake-release-writes: release keys are written and deleted in release.py."""

from foz_lake.history import batch_record_key
from foz_lake.silver import SILVER_PUBLISHED, published_key, silver_run_prefix


class Publisher:
    def __init__(self, lake: object, s3: object) -> None:
        self._lake = lake
        self._s3 = s3

    def publish(self, publish_id: str, data: bytes) -> None:
        self._lake.put_bytes(published_key(publish_id), data)  # expect

    def by_keyword(self, publish_id: str, data: bytes) -> None:
        self._lake.put_bytes(key=published_key(publish_id), data=data)  # expect

    def stream_by_keyword(self, publish_id: str, data: bytes) -> None:
        self._lake.put_stream(chunks=[data], key=published_key(publish_id))  # expect

    def object_by_keyword(self, publish_id: str, data: bytes) -> None:
        self._s3.put_object(Bucket="lake", Key=published_key(publish_id), Body=data)  # expect

    def publish_under_root(self, root: str, publish_id: str, data: bytes) -> None:
        key = f"{root}{published_key(publish_id)}"
        self._lake.put_bytes(key, data)  # expect

    def record(self, dataset: str, batch_id: str, data: bytes) -> None:
        self._lake.put_bytes(batch_record_key(dataset, batch_id), data)  # expect

    def literal(self, publish_id: str, data: bytes) -> None:
        self._lake.put_bytes(f"silver/_published/{publish_id}.json", data)  # expect

    def plain(self, data: bytes) -> None:
        self._lake.put_bytes("gold/_batches/awards/x.json", data)  # expect

    def constant(self, publish_id: str, data: bytes) -> None:
        self._lake.put_stream(f"{SILVER_PUBLISHED}{publish_id}.json", [data])  # expect

    def drop(self, run_id: str) -> None:
        self._s3.delete_objects(  # expect
            Bucket="lake", Delete={"Objects": [{"Key": silver_run_prefix(run_id)}]}
        )
