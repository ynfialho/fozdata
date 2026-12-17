"""Breaks api-core-framework-free: foz_api.core stays framework-free."""

from fastapi import HTTPException

__all__ = ["HTTPException"]
