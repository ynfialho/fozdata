# FOZ-17: pin person-id macro behaviour

- **Goal:** a reference case file pins the person-id macros.
- **Depends on:** —
- **Files:**
  - `transform/tests/fixtures/person_id_cases.csv`
  - `transform/tests/test_person_id_cases.py` (new): pytest cases run against the macros.
- **Steps:**
  1. Write the cases CSV.
- **Acceptance:** `scripts/check.sh` exits 0.
- **Out of scope:** changing the macros.
- **Model:** `sonnet`.
