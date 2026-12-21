# Foz Data: rules for agents

Public-data platform (Brazilian public procurement first). Python 3.12 `uv`
workspace. `AGENTS.md` at the repo root is a symlink to this file.

Implementation plan (architecture, contracts):
https://claude.ai/artifact/Ez53VeKVefPj6LwH7DVS8T

Task board: Plane workspace `fozdata`, project `Foz`, identifier `FOZ`. One issue
per task.

## Before you start

1. Read your task card in the Plane issue. Implement that task and only that task.
2. Create or change only the files the card lists. Need another file? Stop and report.
3. Work on a branch `FOZ-<n>/<slug>` (`FOZ-5/pncp-procurements`). One PR per
   issue; the PR title starts with `FOZ-<n>:`.

History: earlier work used the Plane project `lumescope`, identifier `LUMES`
(`LUMES-<n>`), and T1-T30 used `T<n>-<slug>` branch names. Those names stay in
old branches, commits and PRs; new work uses `FOZ-<n>`.
4. Read the plan sections on architecture, repo boundaries and the source contract
   before writing code. Cards do not repeat them.

## Folder map

Folders marked (planned) arrive with later tasks.

```text
packages/foz_common/   settings, logging, shared types and errors
packages/foz_*/        lake, http, ingest, bronze, datasets, api, cli (planned)
sources/<name>/         one package per data source (planned)
transform/              dbt project: silver per source, gold canonical (planned)
web/                    Next.js SEO pages, Portuguese (planned)
features/               feature maps read by `foz verify`
evals/replay/           merged tasks rerun to measure the delivery system
tests/cassettes/        recorded HTTP responses (planned)
scripts/check.sh        every verification gate in one command
scripts/replay.sh       prepare and grade replay cases
.claude/skills/         verify, deliver, replay, run-playbook, write-playbook
.claude/playbooks/      parameterized recipes; start from _template.md
.claude/templates/      task-card.md, pr-body.md, task-metrics.md
```

## Commands

```sh
uv sync                      # install the workspace
scripts/check.sh             # full gate, same as CI: ruff, pyright, pytest
                             # (coverage >= 80%), pip-audit, gitleaks
scripts/check.sh --fast      # no pytest/pip-audit; what pre-commit runs
foz verify [--kind] [--id]  # behavior proof from features/*.yaml
```

A task is done when every acceptance command in its card passes locally and in
CI. Paste their output in the PR using `.claude/templates/pr-body.md`.

## Code rules

- English for code, identifiers, CLI messages, skills and READMEs. Public SEO
  pages are the only Portuguese text.
- No comments in `.py` files outside tests. Explanations go in the PR body.
- Tests never touch external networks. Local docker-compose services (MinIO) are
  allowed for lake integration tests; external HTTP responses live in
  `tests/cassettes/`.
- Respect import boundaries: sources never import the lake, bronze or API.
- No CPF columns or fields anywhere.

## Lint ratchet

- Rules only get stricter. A new lint, type or semgrep rule lands in the same PR
  that fixes every existing violation.
- Never disable or ignore a rule to make a check pass. No per-file ignore
  without a justification in the PR body.
- A smell found in review becomes, in order of preference: a ruff rule, a
  semgrep rule (with an example in `tests/test_rules/`), a test. Text here is
  the last resort.
- If a check fails twice for the same reason, stop and report the reason.

## Playbooks

Repeatable work (new source, new dataset, backfill) follows a playbook in
`.claude/playbooks/`. Use the `run-playbook` skill to execute one and
`write-playbook` to add one. Playbooks never name a real source outside examples.

## Delivery

The manager session turns an approved plan into issues and merged PRs with the `deliver` skill.
It measures itself with the metrics comment on every Done issue and the
`replay` skill over `evals/replay/`.
