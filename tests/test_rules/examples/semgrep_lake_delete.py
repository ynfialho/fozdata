"""Violates delete-in-lume-lake: the lake never deletes objects."""


class Lake:
    def __init__(self, s3: object) -> None:
        self._s3 = s3

    def delete(self, key: str) -> None:
        self._s3.delete_object(Bucket="raw", Key=key)
