# FOZ-99: a correct card

- **Goal:** one sentence.
- **Depends on:** —
- **Files:**
  - `scripts/check_card.py`: reads `scripts/file_entries.py` and `/v1/companies`.
  - `scripts/brand_new.py` (new): serves text/csv.
  - `transform/tests/` (dbt tests)
  - `transform/tests/fixtures/person_id_cases.csv`
  - `tests/test_person_id_cases.py`
  - `packages/foz_api/src/foz_api/migrations/`
  - `packages/foz_api/tests/`
  - `brand_new_folder/` (new)
  - `brand_new_folder/module.py` (new)
  - `Dockerfile.api`
  - `.gitignore`
- **Steps:**
  1. Do it.
- **Acceptance:** `scripts/check.sh` exits 0.
- **Out of scope:** nothing.
- **Model:** `sonnet`.
