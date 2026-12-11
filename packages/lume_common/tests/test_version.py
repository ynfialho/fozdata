"""Smoke test for the package skeleton."""

import lume_common


def test_version() -> None:
    assert lume_common.__version__ == "0.0.0"
