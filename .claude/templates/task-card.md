- **Goal:** one sentence on the observable outcome.
- **Depends on:** issue ids that must be merged first (`FOZ-4, FOZ-5`), or `—`.
- **Files:** every file or folder this task creates or changes. Nothing else may change.
- **Steps:**
  1. Concrete step, naming the file it touches.
  2. Next step.
- **Acceptance:** commands that must exit 0 locally and in CI, for example
  `scripts/check.sh` and `foz verify --id <feature id>`.
- **Out of scope:** what this task must not do, even if it looks related.
- **Model:** `haiku` (mechanical change that follows an existing pattern),
  `sonnet` (default; follows a pattern with some judgment) or `opus` (sets a
  pattern others copy; the PR needs human review).
