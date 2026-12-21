- **Goal:** one sentence on the observable outcome.
- **Depends on:** issue ids that must be merged first (`FOZ-4, FOZ-5`), or `—`.
- **Files:**
  - `path/to/existing_file.py`: what changes in it.
  - `path/to/new_file.py` (new): why it is needed.
  - `path/to/folder/`
  - `transform/tests/` (dbt tests)
- **Steps:**
  1. Concrete step, naming the file it touches.
  2. Next step.
- **Acceptance:** commands that must exit 0 locally and in CI, for example
  `scripts/check.sh` and `foz verify --id <feature id>`.
- **Out of scope:** what this task must not do, even if it looks related.
- **Model:** `haiku` (mechanical change that follows an existing pattern),
  `sonnet` (default; follows a pattern with some judgment) or `opus` (sets a
  pattern others copy).
