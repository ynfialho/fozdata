"""Breaks sources-boundary: the lume_ingest package root is off limits too."""

from lume_ingest import run

__all__ = ["run"]
