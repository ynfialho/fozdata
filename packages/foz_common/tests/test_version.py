"""Smoke test for the package skeleton."""

import foz_common


def test_version() -> None:
    assert foz_common.__version__ == "0.0.0"
