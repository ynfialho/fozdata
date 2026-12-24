"""The arguments of a tool: the fields of its model and no others.

The SDK builds its own model from a tool's signature, which drops an argument it
does not have, so a call would answer something other than what was asked. Every
tool gives :class:`foz_api.mcp.tools.ToolSpec` a model of this kind instead.
"""

from typing import Any

from mcp.server.mcpserver.utilities.func_metadata import ArgModelBase
from pydantic import ConfigDict, model_validator


class ToolArguments(ArgModelBase):
    """The input of a tool; its fields and their defaults make the schema."""

    model_config = ConfigDict(extra="forbid")

    @classmethod
    def hint(cls) -> str:
        """Return what to tell a caller that sent an argument the tool lacks."""
        named = ", ".join(f"`{name}`" for name in cls.model_fields)
        return f"The arguments are: {named}."

    @model_validator(mode="before")
    @classmethod
    def only_known(cls, data: Any) -> Any:
        """Refuse an argument the tool does not have, instead of dropping it."""
        unknown = [name for name in data if name not in cls.model_fields]
        if unknown:
            named = ", ".join(repr(name) for name in unknown)
            msg = f"Unknown argument {named}. {cls.hint()}"
            raise ValueError(msg)
        return data
