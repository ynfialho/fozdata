### T<n> — <short title> (<model>)

- **Goal:** one sentence on the observable outcome.
- **Depends on:** task IDs that must be merged first (`T4, T5`), or `—`.
- **Files:** every file or folder this task creates or changes. Nothing else may change.
- **Steps:**
  1. Concrete step, naming the file it touches.
  2. Next step.
- **Acceptance:** commands that must exit 0 locally and in CI, for example
  `scripts/check.sh` and `lume verify --id <feature id>`.
- **Out of scope:** what this task must not do, even if it looks related.
- **Model:** `small` (Haiku or Sonnet; follows an existing pattern) or `strong`
  (Opus; sets a pattern others copy; the PR needs human review).
