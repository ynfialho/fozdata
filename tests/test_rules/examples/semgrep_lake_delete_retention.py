"""Allowed by delete-in-foz-lake: retention is the one module that deletes."""


class RunLake:
    def __init__(self, s3: object) -> None:
        self._s3 = s3

    def delete_run_objects(self, keys: list[str]) -> None:
        self._s3.delete_objects(
            Bucket="lake", Delete={"Objects": [{"Key": key} for key in keys]}
        )
