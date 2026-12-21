"""The one place that may skip: the service helper."""

import os

import pytest


def unavailable(message: str) -> None:
    if os.environ.get("FOZ_ALLOW_SERVICE_SKIP") == "1":
        pytest.skip(message)
    pytest.fail(message)
