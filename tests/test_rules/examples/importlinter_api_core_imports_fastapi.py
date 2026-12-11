"""Breaks api-core-framework-free: lume_api.core stays framework-free."""

from fastapi import HTTPException

__all__ = ["HTTPException"]
