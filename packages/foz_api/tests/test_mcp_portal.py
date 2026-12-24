"""The portal page about MCP lists the tools the server registers."""

import re
from pathlib import Path

from foz_api.mcp.tools import TOOLS

CONTENT = Path(__file__).parents[3] / "web" / "src" / "content" / "mcp.ts"
TOOL_NAME = re.compile(r'^\s*name: "([^"]+)",$', re.MULTILINE)


def test_portal_lists_the_registered_tools() -> None:
    listed = TOOL_NAME.findall(CONTENT.read_text(encoding="utf-8"))

    assert sorted(listed) == sorted(spec.name for spec in TOOLS)
