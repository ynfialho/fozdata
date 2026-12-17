"""Breaks common-is-leaf: foz_common must not import other project packages."""

import foz_lake

__all__ = ["foz_lake"]
