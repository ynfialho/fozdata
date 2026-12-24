import { describe, expect, it } from "vitest";

import { MCP_SERVER_NAME, MCP_TOOLS, claudeCodeConfig, cursorConfig, mcpUrl } from "./mcp";

const API = "https://api.example.test";

function serverOf(config: string): unknown {
  return (JSON.parse(config) as { mcpServers: Record<string, unknown> }).mcpServers[MCP_SERVER_NAME];
}

describe("MCP setup", () => {
  it("serves MCP under the public API URL", () => {
    expect(mcpUrl(API)).toBe(`${API}/mcp`);
  });

  it("has Claude Code read the key from the environment", () => {
    expect(serverOf(claudeCodeConfig(API))).toEqual({
      type: "http",
      url: `${API}/mcp`,
      headers: { Authorization: "Bearer ${FOZ_API_KEY}" },
    });
  });

  it("has Cursor read the key from the environment", () => {
    expect(serverOf(cursorConfig(API))).toEqual({
      url: `${API}/mcp`,
      headers: { Authorization: "Bearer ${env:FOZ_API_KEY}" },
    });
  });

  it("summarizes each tool once", () => {
    const names = MCP_TOOLS.map((tool) => tool.name);
    expect(new Set(names).size).toBe(names.length);
    expect(MCP_TOOLS.filter((tool) => tool.summary === "")).toEqual([]);
  });
});
