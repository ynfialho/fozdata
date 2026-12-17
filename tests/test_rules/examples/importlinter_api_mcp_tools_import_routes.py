"""Breaks api-mcp-tools-boundary: MCP tools must not import the HTTP routes."""

import foz_api.http

__all__ = ["foz_api"]
