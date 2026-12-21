# FOZ-20: Billing: history flag on plans

- **Goal:** each plan says whether it may read data outside the hot window.
- **Depends on:** —
- **Files:** a new migration in `packages/foz_api/src/foz_api/migrations/`, `core/limits.py` (`PlanLimits.history`), `packages/foz_cli/src/foz_cli/bench.py`, `packages/foz_api/tests/`.
- **Steps:**
  1. Migration: `billing.plans.history boolean not null default false`.
- **Acceptance:** `scripts/check.sh` exits 0 locally and in CI.
- **Out of scope:** enforcing it.
- **Model:** `haiku`.
