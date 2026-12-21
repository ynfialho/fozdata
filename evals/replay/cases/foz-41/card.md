# FOZ-41 — A28: MCP tool describe_dataset

- **Goal:** `describe_dataset(name)` returns fields, types, descriptions, hot window, licence and an example query, from the registry.
- **Plan:** Fase 2, task A28.
- **Depends on:** A27 (merged at the parent commit).
- **Files:** `packages/foz_api/src/foz_api/mcp/tools/describe_dataset.py` (new), `packages/foz_api/src/foz_api/mcp/tools/__init__.py` (register), `packages/foz_api/src/foz_api/mcp/server.py` (a column types reader and the deps `install_mcp` passes to the tools), `packages/foz_api/src/foz_api/http/server.py` (call `install_mcp` with them), `packages/foz_api/tests/`.
- **Steps:** follow `search_catalog`'s pattern; unknown name returns a tool error listing valid names.
- **Acceptance:** tests pass; `scripts/check.sh` exits 0 locally and in CI.
- **Out of scope:** other tools.
- **Model:** haiku.
