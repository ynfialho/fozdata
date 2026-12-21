# FOZ-20 — A7: Billing — history flag on plans

- **Goal:** each plan says whether it may read data outside the hot window: free cannot, paid plans can.
- **Plan:** Fase 2, task A7; decision row Dados quentes e frios.
- **Depends on:** —
- **Files:** a new migration in `packages/foz_api/src/foz_api/migrations/`, `packages/foz_api/src/foz_api/core/auth.py` (`PlanLimits.history` and the key resolve query), `packages/foz_cli/src/foz_cli/bench.py` (the bench plan row sets `history`), `packages/foz_api/tests/`, `packages/foz_cli/tests/test_bench.py`.
- **Steps:**
  1. Migration: `billing.plans.history boolean not null default false`; set true for every plan except free.
  2. Load it into `PlanLimits`.
- **Acceptance:** migration test up from the current schema; limits test; `scripts/check.sh` exits 0 locally and in CI.
- **Out of scope:** enforcing it (A25).
- **Model:** haiku.
