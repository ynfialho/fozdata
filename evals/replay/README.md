# Replay set

Merged tasks that can be run again from their parent commit. It measures the
delivery system (manager, developer briefs, models, skills, `CLAUDE.md`), not
one PR. Run it before and after a change to any of those and compare.

## Cases

`cases/<case>/` holds:

- `card.md`: the task card as it was handed to the developer.
- `case.env`: `PARENT` (start commit), `MERGE` (the merged solution),
  `REFERENCE_TESTS` (test files and fixtures from the merge, never empty),
  `REFERENCE_DESELECT` (optional pytest node ids to skip, for known flaky
  tests), `ACCEPTANCE` (command that must exit 0), `MODEL` (the card's model) and `NEEDS` (local
  services the acceptance requires).

| Case | What it exercises |
| --- | --- |
| foz-19 | Small schema change in one package (registry) |
| foz-20 | SQL migration plus loading it into code across packages |
| foz-26 | dbt macro dispatch between Postgres and DuckDB |
| foz-29 | dbt silver models on the lake target, parity test (needs MinIO) |
| foz-41 | New MCP tool following an existing pattern |
| foz-43 | Larger MCP tool that also needs query changes |

## Grading

`scripts/replay.sh grade` records, per case:

- **Acceptance**: the card's commands on the developer's commit:
  `scripts/check.sh`, plus the card's own checks. foz-29 also runs the
  `cgu_sanctions` parity test with `CI=true`, which builds
  `--target lake --select silver.cgu_sanctions` with `foz transform` on MinIO
  and fails instead of skipping when MinIO is down. This is the pass/fail gate.
- **Reference tests**: the tests from the merged PR, run against the
  developer's code, with `CI=true` so a missing local service fails instead of
  skipping. The row shows the passed, failed, skipped and deselected counts.
  A failure here is a signal, not a verdict: an import or
  name error usually means the developer chose a different interface where
  the card left it open. Read the log before counting it as a defect.
- **Files changed** and **Outside reference**: how many files the developer
  touched, and how many of those the merged PR did not. A high number points
  to scope creep or to a card that left out files.
- **Tokens**, **Minutes**: from the developer Agent's usage report, passed by
  the manager.

`scripts/replay.sh oracle <case> <label>` grades the merged solution the same
way. Its table is the ceiling for this machine: a failure there comes from the
environment, so it does not count against a developer run.

Logs go to `results/logs/<label>/` (git-ignored). The result table goes to
`results/<label>.md` and is committed, so runs can be compared over time.

## Adding a case

Pick a merged task whose card was self-contained. Copy its card to
`cases/foz-<n>/card.md`, write `case.env` with the merge commit, its first
parent and the test files the merge changed, and check it with
`scripts/replay.sh list`. Retire a case when the code it touches has been
rewritten so much that its parent no longer resembles `main`.
