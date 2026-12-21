"""Violates delete-in-foz-lake: only retention.py itself may delete."""


class Sweeper:
    def __init__(self, s3: object) -> None:
        self._s3 = s3

    def delete_run_objects(self, keys: list[str]) -> None:  # expect
        self._s3.delete_objects(  # expect
            Bucket="lake", Delete={"Objects": [{"Key": key} for key in keys]}
        )
