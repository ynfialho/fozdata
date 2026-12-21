# FOZ-43 — A30: MCP tool get_company

- **Goal:** `get_company(cnpj)` returns the company record and its recent procurement summary, the same data as the supplier profile.
- **Plan:** Fase 2, task A30.
- **Depends on:** A27 (merged at the parent commit).
- **Files:** `packages/foz_api/src/foz_api/mcp/tools/get_company.py` (new), `packages/foz_api/src/foz_api/mcp/tools/__init__.py` (register), `packages/foz_api/src/foz_api/mcp/server.py` (a reader of the calling account, meter and datasets, passed in the tool deps), `packages/foz_api/src/foz_api/core/query.py` (lookups that order and filter, for the recent procurements), `packages/foz_api/src/foz_api/http/routes/companies.py` (follow the `lookup_query` change), `packages/foz_api/tests/`.
- **Steps:** validate and normalize the CNPJ; unknown CNPJ returns a tool error. Sanctions are included only if `FOZ_PORTAL_SHOW_SANCTIONS`-equivalent API rules allow it today.
- **Acceptance:** tests pass; `scripts/check.sh` exits 0 locally and in CI.
- **Out of scope:** other tools.
- **Model:** haiku.
