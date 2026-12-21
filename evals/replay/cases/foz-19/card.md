# FOZ-19 — A6: Registry — hot_window per dataset

- **Goal:** each time-based dataset declares its hot window in `registry.yaml`; datasets without one (entity tables such as `company`) stay fully hot.
- **Plan:** Fase 2, task A6; decision row Dados quentes e frios.
- **Depends on:** —
- **Files:** `packages/foz_datasets/src/foz_datasets/registry.py`, `packages/foz_datasets/src/foz_datasets/registry.yaml`, `packages/foz_datasets/tests/`.
- **Steps:**
  1. Add optional `hot_window: {column: <field>, months: <int>}` to `DatasetSpec`; `months` defaults to 12; `column` must be one of `fields` and a date or timestamp.
  2. Set it on procurements, contracts, awards, procurement_items and sanctions; leave company without it.
  3. Expose a helper that returns the window start for a given date.
- **Acceptance:** unit tests for parsing, defaults and invalid columns; `scripts/check.sh` exits 0 locally and in CI.
- **Out of scope:** using the window anywhere (A18, A20, A25).
- **Model:** sonnet.
