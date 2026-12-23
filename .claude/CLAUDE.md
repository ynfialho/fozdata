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
4. Read the plan sections on architecture, repo boundaries and the source contract
   before writing code. Cards do not repeat them.

History: earlier work used the Plane project `lumescope`, identifier `LUMES`
(`LUMES-<n>`), and T1-T30 used `T<n>-<slug>` branch names. Those names stay in
old branches, commits and PRs; new work uses `FOZ-<n>`.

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

## Rules and what enforces them

| Rule | Enforced by |
|---|---|
| English for code, identifiers, CLI messages, skills and READMEs; Portuguese only in public SEO pages | docs only |
| No comments in `.py` files outside `tests/`; pragmas (`# noqa`, `# type: ignore`) are allowed | `scripts/check_no_comments.py` in `check.sh`; `tests/test_rules/test_rules.py` |
| Import boundaries: sources never import the lake, bronze or API | `.importlinter`, `lint-imports` in `check.sh` |
| An expected failure inherits `FozError` and reaches the user as one line with exit 1, never a traceback; a bug does not inherit it | `FozGroup` in `packages/foz_cli/src/foz_cli/main.py`; `packages/foz_cli/tests/test_error_boundary.py` runs every command found in the click group without `FOZ_LAKE_*` |
| No CPF columns or fields anywhere | semgrep `cpf-identifier`, `cpf-column` in `.semgrep/fozdata.yml` |
| Only `foz_http` uses an HTTP client library | semgrep `http-client-outside-foz-http` |
| Only `foz_lake/retention.py` plans and `foz_lake/release.py` performs the deletion of lake objects | semgrep `delete-in-foz-lake` |
| Only `foz_lake/release.py` writes or deletes keys under `_published/`, `_batches/` and `_runs/` (tests excluded) | semgrep `lake-release-writes`; `packages/foz_lake/tests/test_release.py` |
| `print()` only in `foz_cli` | semgrep `print-outside-foz-cli` |
| `foz_api` paginates on (updated_at, row_id), never OFFSET | semgrep `offset-in-foz-api-sql`, `offset-in-foz-api-sql-file` |
| dbt macros quote values with `sql_string()`, never `'{{ env_var(...) }}'` or `'{{ var(...) }}'` | semgrep `dbt-unquoted-sql-string`; `tests/test_parsing_macros.py` |
| Coverage at least 80% | `check.sh` (`pytest --cov-fail-under=80`); `tests/test_check_script.py` |
| No secrets in the repo | gitleaks in `check.sh` |
| Gates are never piped (`check.sh`, pytest) | `.claude/hooks/no-pipe-exit.py`; `tests/test_no_pipe_exit_hook.py` |
| Latency benchmarks stay out of the gate | `bench` marker in `pyproject.toml`; `tests/test_rules/test_bench_marker.py` |
| MCP `INSTRUCTIONS` list every registered tool | generated from `TOOLS` by `build_instructions`; `packages/foz_api/tests/test_mcp.py` |
| Every settings field has a line in `.env.example` and a variable, secret or exemption in `deploy/railway/environment.toml` | `tests/test_settings_docs.py` |
| Every import is declared by the package that uses it: runtime `dependencies`, or the `test` group for test-only imports; each DEP002 entry in `per_rule_ignores` is justified in the PR body | deptry step in `check.sh` (src and tests scanned separately, ignores from `scripts/deptry_ignores.py`); `tests/test_deptry_ignores.py` |
| Every `hot_window` declares `null_is_hot`; a missing value fails registry loading | `HotWindow` and `DatasetSpec` validation in `foz_datasets/registry.py`; `packages/foz_datasets/tests/test_registry.py` |
| Only `foz_common` builds a `ZoneInfo`; a timestamp becomes a local date or month only through `foz_common.clock` (`local_date`, `local_month`, which reject a naive datetime), and `HotWindow.window_start` takes an aware `datetime` plus the zone, never a `date` | semgrep `zoneinfo-outside-foz-common`; pyright; `packages/foz_common/tests/test_clock.py` |
| Every gold registry key column is `not_null`, and `unique` (or `unique_combination` on a composite key) | `tests/test_gold_contracts.py` |
| A task card's Files is a bullet list (`- `path` (new) (dbt tests): note`) whose entries match a file of `origin/main` or are marked `(new)` in a tracked folder (files of blocking cards via `--after`), and whose Python tests sit under the pytest `testpaths` | `scripts/check_card.py` and `scripts/file_entries.py`, run by the `deliver` skill before it creates an issue; `tests/test_check_card.py` |
| A PR changes only files listed in its Files section; any other changed file is under Authorized additions with a reason | `scripts/check_pr_files.py` and `scripts/file_entries.py`, job `files` in `.github/workflows/pr-files.yml` (reruns when the PR body is edited, compares with the PR's own base); `tests/test_check_pr_files.py`, `tests/test_pr_files_workflow.py` |
| Tests never touch external networks | `--block-network` in `pyproject.toml` addopts |
| A test that expects an error says which one: `pytest.raises` on a broad class (`psycopg.Error`, `duckdb.Error`, `Exception`, `OSError`, ...) sets `match`, or names a specific class; a tuple written in the call (or in `expected_exception=`) that holds `psycopg.Error`, `duckdb.Error` or `Exception` sets a non-empty `match` too; a tuple held in a variable is not checked | ruff `PT` with `raises-extend-require-match-for` in `ruff.toml`; semgrep `pytest-raises-tuple-without-match` |
| Integration tests reach compose services only through `require(service)`, which fails with the service, host, port and variable named (skips only with `FOZ_ALLOW_SERVICE_SKIP=1`, never in CI); a 403 or clock skew from the lake always fails | semgrep `pytest-skip-outside-services`; `tests/fixtures/services.py`; `tests/test_services.py` |
| No `LUME_*` variable is left in the environment or `.env`; `Settings` names it and says to rename it to `FOZ_*` | `Settings` in `packages/foz_common/src/foz_common/settings.py`; `packages/foz_common/tests/test_settings.py` |
| Rules only get stricter: a new lint, type or semgrep rule lands in the PR that fixes every existing violation | docs only |
| Never disable a rule to make a check pass: every suppression comment (`noqa`, `type: ignore`, `pyright`, `nosemgrep`, `nosec`, `deptry: ignore`, `pragma: no cover`, `eslint-disable` and `eslint` config comments, `@ts-*`, `sqlfluff:` config) is counted per file and literal directive text in `scripts/suppressions.toml`; bare ones and a file-wide `type: ignore` are refused; an entry can be added only as a reviewed change to that file (`scripts/check_pr_files.py` forces the PR to list it), and stale entries fail; gitleaks ignores its inline allow marker (`--ignore-gitleaks-allow`); a per-file ignore needs a justification in the PR body | `scripts/check_suppressions.py` in `check.sh`; `tests/test_check_suppressions.py` (per-file ignores: docs only) |

A repeated mistake against a `docs only` rule is fixed in the same change at a
higher level (architecture, types, lint or test), not with more text here. A new
check adds or updates its row in the same PR. A row is dropped when the mistake
can no longer happen.

## Code rules

- Explanations for code go in the PR body, not in comments.
- Lake integration tests may use local docker-compose services (MinIO). External
  HTTP responses are recorded in `tests/cassettes/`.

## Lint ratchet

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
