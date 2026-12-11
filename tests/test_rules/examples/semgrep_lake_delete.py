"""Violates delete-in-lume-lake: the lake never deletes objects."""

import shutil
from pathlib import Path


class Lake:
    def __init__(self, s3: object, is_deleted: bool) -> None:
        self._s3 = s3
        self.is_deleted = is_deleted
        self.deleted_at = None

    def delete(self, key: str) -> None:  # expect
        self._s3.delete_object(Bucket="raw", Key=key)  # expect

    def purge_bucket(self) -> None:  # expect
        pass

    def clean(self, path: Path) -> None:
        path.unlink()  # expect
        shutil.rmtree(path)  # expect
        if self.is_deleted or self.deleted_at:
            return
