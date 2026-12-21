---
name: replay
description: Measure the Foz Data delivery system by rerunning merged tasks from evals/replay. Use before and after changing a developer model, the deliver or verify skill, the task-card template or CLAUDE.md, or when asked to run the replay set or compare models.
---

# Replay

The manager reruns merged tasks from their parent commit with the current
setup and compares the result table with an earlier run. Cases and grading are
described in `evals/replay/README.md`.

## 1. Plan the run

- Pick a label: `<yyyy-mm-dd>-<what changed>`, for example
  `2027-01-10-sonnet-for-haiku-cards`.
- Decide what varies (model, skill version, brief) and keep everything else
  fixed. One variable per run.
- Find the run to compare with in `evals/replay/results/`. If there is none,
  run the current setup first as the baseline.
- Run the oracle once per machine or when the toolchain changes:
  `scripts/replay.sh oracle <case> oracle-<yyyy-mm-dd>` for every case. It
  grades the merged solution, so any failure there is the environment (flaky
  or slow tests, missing services), not the developer. Known example: at the
  parents of foz-19, foz-20, foz-41 and foz-43, `test_bench.py::
  test_rate_limiter_adds_less_than_2ms_to_p95` is flaky under load (fixed in
  FOZ-48).
- Check `NEEDS` in each case (`scripts/replay.sh list`, then the case file).
  Start MinIO with `docker compose up -d minio` for cases that need it.

## 2. Run each case

For each case, up to 2 in parallel:

1. `scripts/replay.sh prepare <case> <label>` prints the worktree, the branch
   and the card.
2. Spawn one developer Agent WITHOUT isolation (the worktree already exists),
   with the model under test. Brief = the card, the plan sections it cites,
   and: "Work only in `<worktree>`: use absolute paths under it for every Read,
   Edit and Write and prefix every shell command with `cd <worktree> &&`.
   Commit on the current branch, do not push, run the `verify` skill and
   report the acceptance outputs." Do not mention that this is a replay or
   point to the merged solution.
3. No review rounds and no `SendMessage` fixes: a replay measures the first
   pass. Exception: when the label says it measures review, allow the normal
   rounds and record them in `--note`.
4. `scripts/replay.sh grade <case> <label> --model <m> --tokens <n> --minutes <n>`
   with the Agent's `subagent_tokens` and `duration_ms` (in minutes).

## 3. Compare and record

- Read every failing log in `evals/replay/results/logs/<label>/` and tell an
  interface difference or an oracle failure apart from a real defect. Put the
  verdict in the table's Note column by editing `results/<label>.md`.
- Add a short summary under the table: pass rate, tokens and minutes against
  the baseline, and the decision taken (keep, revert, change cards).
- Commit `evals/replay/results/<label>.md` in a PR through the `deliver` skill.

## 4. Clean up

For each case: `git worktree remove --force <worktree>` and
`git branch -D replay/<case>-<label>`. Replay branches are never pushed.
