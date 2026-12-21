# FOZ-29 — A16: Silver CGU sanctions models on DuckDB

- **Goal:** the CGU sanctions silver models build on the lake target with parity against Postgres for the same bronze fixture.
- **Plan:** Fase 2, task A16.
- **Depends on:** A11, A12, A13 (merged at the parent commit).
- **Files:** `transform/models/silver/cgu_sanctions/*.sql`, `transform/dbt_project.yml` (`cgu_sanctions: +tags: [lake]` under silver), `transform/tests/fixtures/cgu_sanctions_bronze.ndjson`, `tests/test_silver_parity.py`, `packages/foz_cli/tests/test_transform_lake.py`.
- **Steps:** same as A14 for `cgu_sanctions`, output under `silver/cgu_sanctions/`. A14 (PNCP, FOZ-27) and A15 (Receita, FOZ-28) are merged at the parent commit and are the pattern to follow.
- **Acceptance:** `dbt build --target lake --select silver.cgu_sanctions` passes on MinIO; parity test passes; `scripts/check.sh` exits 0 locally and in CI.
- **Out of scope:** other sources, gold.
- **Model:** sonnet.
