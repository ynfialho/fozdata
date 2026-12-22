"""Allowed by lake-release-writes and delete-in-foz-lake: release.py owns them."""


class Release:
    def __init__(self, lake: object, s3: object) -> None:
        self._lake = lake
        self._s3 = s3

    def put_publication(self, key: str, data: bytes) -> None:
        self._lake.put_bytes(f"silver/_published/{key}", data)

    def delete_run_objects(self, keys: list[str]) -> None:
        self._s3.delete_objects(
            Bucket="lake", Delete={"Objects": [{"Key": key} for key in keys]}
        )
        self._s3.delete_objects(
            Bucket="lake", Delete={"Objects": [{"Key": "gold/_runs/x/y.parquet"}]}
        )
