"""Breaks sources-boundary: the foz_ingest package root is off limits too."""

from foz_ingest import run

__all__ = ["run"]
