# FOZ-26 — A13: latest_version macro on DuckDB

- **Goal:** `latest_version` picks the same latest record per key on DuckDB as on Postgres.
- **Plan:** Fase 2, task A13.
- **Depends on:** A10 (merged at the parent commit).
- **Files:** `transform/macros/latest_version.sql`, `transform/tests/fixtures/` (cases CSV), `tests/` (the cross-target test, next to `tests/test_parsing_macros.py`).
- **Steps:**
  1. Dispatch variants; DuckDB may use `QUALIFY row_number()`.
  2. Test with ties and nulls in the ordering column on both targets.
- **Acceptance:** tests pass on both targets; `scripts/check.sh` exits 0 locally and in CI.
- **Out of scope:** models.
- **Model:** sonnet.
