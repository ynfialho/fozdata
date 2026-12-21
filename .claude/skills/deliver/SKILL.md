---
name: deliver
description: Act as manager for Foz Data work. Turn an approved plan into Plane issues, run one developer subagent per task in its own worktree, review, merge and close. Use when the user approves a plan, asks to run the plan, or asks to deliver or continue the next tasks.
---

# Deliver

The main session is the manager. It plans, files issues, spawns developers,
routes review findings and merges. It never writes task code itself.

## Plane

- Workspace `fozdata`, project Foz, id `5c7de9eb-6efc-42aa-a75c-0490332cc557`,
  identifier `FOZ`.
- State ids: Todo `5e07cdb5-7eb3-478d-bbbc-76d45f4e0190`, In Progress
  `ce739d94-3ac2-415a-9945-59b62b2623a1`, Done
  `177d24f9-e33d-4905-9637-75ecdc2c7e40`, Cancelled
  `ded36a9c-d685-495f-a14d-ae6a8e794959`.
- The Plane MCP `workitem update` does not accept `fields`. Pass state,
  assignee and the other attributes as top-level arguments.

## 1. Plan

- Scope and definitions go to the implementation plan (the Claude Doc linked in
  `.claude/CLAUDE.md`) as suggestions, not decisions.
- Add a tasks table: ID, task, depends on, model (`haiku`, `sonnet`, `opus`).
  Group tasks into waves of work that can run in parallel.
- Make tasks as small as possible. Several small PRs review better than one big one.

## 2. Issues

Only after the user approves the plan:

- Run `git fetch origin` first, so the check sees the current `origin/main`.
  Write each card in the `.claude/templates/task-card.md` format and save it to
  a temporary file. Run `uv run python scripts/check_card.py <card.md>` and fix
  the card until it exits 0. Pass `--after <blocker card.md>` once for the card
  of every task that blocks this one, so the files those cards create (`(new)`)
  count as existing. Only then create the Plane issue, body in that format.
- The Files field is one bullet per path: ``- `path` (new) (dbt tests): note``.
  Only the first backticked token is the path; markers and the note are
  optional. A folder ends in `/`. A glob uses `*` inside a folder and `**`
  across folders. Every entry must match a file of `origin/main` or be marked `(new)`
  with a tracked parent folder (or a parent folder also listed as `(new)`).
  Python tests (`test_*`, `*_test.py`, `conftest.py`) go under the pytest
  `testpaths` (`packages`, `sources`, `tests`); a `tests/` folder outside them
  holds dbt tests and is marked `(dbt tests)`.
- Record dependencies as `blocked_by` relations (`workitem_relation`).
- Write each `FOZ-<n>` back to the plan table.

## 3. Execute

- Pick tasks whose blockers are all Done and whose `Files` do not overlap any
  running task.
- Assign the issue to the user and move it to In Progress.
- Run `git fetch origin` before each spawn.
- Spawn one Agent per task with `isolation: worktree` and the card's `Model`.
  `Agent` accepts `haiku`, `sonnet` or `opus`; map legacy card values
  `small` to `sonnet` and `strong` to `opus`.
  Brief = the card, the plan sections it cites, and the note that bench tests
  (`-m bench`) run in the `bench` CI job, not in `scripts/check.sh`. Also
  "create branch `FOZ-<n>/<slug>` from `origin/main`, commit on it, do not push,
  run the `verify` skill (`scripts/check.sh` and `foz verify`) and return the
  acceptance outputs and the `foz verify` table". The manager fills
  `.claude/templates/pr-body.md` from that report.
- Record the worktree path and branch of each task. Step 4 may need them.
- Start a metrics tally per task for step 6: the model run, and the
  `subagent_tokens` and `duration_ms` of every developer call.
- Run independent tasks of a wave in parallel.

## 4. Review

- Run `/code-review` at medium level on the branch. At most 2 rounds; a 3rd only
  when round 2 finds something important.
- Each round also asks whether a new or stricter lint applies (lint ratchet in
  `.claude/CLAUDE.md`). If so, the fix and the rule land in the same PR.
- Send findings and CI failures to the SAME developer subagent with
  `SendMessage`. It has the context. The manager does not fix them itself.
- Count each review round, its findings (important and other) and each
  `SendMessage` fix round in the task's tally.
- If that subagent cannot be resumed, spawn a fresh Agent WITHOUT isolation.
  Tell it to keep working on branch `FOZ-<n>/<slug>` in the recorded worktree
  path. The working directory resets between calls, so it must use absolute
  paths under the worktree for every Read, Edit and Write, and prefix every
  shell command with `cd <worktree> &&` (or use `git -C <worktree>`).

## 5. Merge

- Push the branch and open the PR with `.claude/templates/pr-body.md`. The title
  starts with `FOZ-<n>:`. Fill its Files section from the card and list every
  changed file outside it under Authorized additions with a reason; the
  `PR files` check fails otherwise, and reruns when the body is edited. A PR
  that adds or changes an enforced rule also updates its row in the rule table in
  `.claude/CLAUDE.md`.
- Every PR merges when CI is green, strong (`opus`) tasks included.
- Read the head commit with `gh pr view <n> --json headRefOid`. Start the
  watcher as a Bash command with `run_in_background` (a foreground poll blocks
  sleep and caps at 10 minutes). It waits until `gh pr checks <n>` lists all of
  `check`, `bench` and `files` (one listed job alone can look green), then runs
  `gh pr checks <n> --watch && gh pr merge <n> --squash --match-head-commit <sha>`
  with the sha it read. No `--delete-branch`.
- Judge the merge by `gh pr view <n> --json state` being `MERGED`. Route ANY
  failure back to the developer: a red check, or a refused merge such as a
  branch behind main. Count red CI runs and refused merges in the tally.
- A branch behind main is updated by the developer with `git merge origin/main`
  and a normal push. Never rebase and force push.
- Never run `/ship` or `/steward`.

## 6. Close

Only after the PR state is `MERGED`:

- Run `git worktree remove --force <path>` (worktrees often hold untracked
  `.DS_Store`), then `git branch -D <branch>` (squash merges are never "fully
  merged", so `-d` fails), then `git push origin --delete <branch>` if the
  remote branch still exists.
- Move the issue to Done and comment evidence and metrics in the
  `.claude/templates/task-metrics.md` format: PR link, `scripts/check.sh`
  result, decisions taken and the task's tally. Count files outside the card
  with `git diff --name-only` on the merge commit against the card's `Files`.
- Pull the next unblocked task and repeat from step 3.
- After two failures with the same cause, at any step, stop. Leave the issue
  out of Done, comment the metrics block in the same format with the first
  line `Escalated.`, the PR link if there is one, the tally so far and
  `escalated: yes: <cause>`, then report the cause.

## 7. Measure

The metrics comments are the eval data of the delivery system itself.

- Every 10 Done tasks, and before changing a developer model, this skill, the
  `verify` skill, the task-card template or `CLAUDE.md`: read the metrics
  comments of the last Done issues and of every escalated issue that is not
  Done, and summarize, per card model, first-pass
  rate (no review findings and no CI failure), mean review rounds, mean
  developer tokens and escalations. Post the summary as a comment on the issue
  of the change, or report it to the user.
- A model mapping or prompt change only lands with evidence: run the `replay`
  skill on the current setup and on the change, and put both result tables
  in the PR.
- Use the numbers to pick models: a card model whose tasks often need 2+
  review rounds moves up; one whose tasks pass first time at lower cost stays
  or moves down.

## 8. External actions

Railway, GitHub settings or secrets, renames outside the repo, deletes and
anything that spends money: prepare the change, ask the user first, and run it
only after approval. Never print secret values.
