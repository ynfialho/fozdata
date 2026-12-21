---
name: verify
description: Prove a Foz Data change works before opening or updating a PR. Runs scripts/check.sh and `foz verify` against the feature maps in features/*.yaml, then pastes the summary into the PR body. Use when finishing a task, when asked to verify, or before /code-review.
---

# Verify

Produce the evidence a PR needs: static gates plus behavior proof.

## 1. Static gates

```sh
scripts/check.sh
```

It must print `All checks passed.` and exit 0. If a check fails, fix the cause.
Never disable a rule or add an ignore to pass. If the same check fails twice
for the same reason, stop and report the reason.

## 2. Behavior proof

`foz verify` reads `features/*.yaml`, runs each item, writes a report under
`.verify/` (git-ignored: `report.md`, `report.json`, `screens/`) and prints a
PASS/FAIL/SKIP table.

```sh
foz verify --id <feature id>        # the items your task added or touched
foz verify --kind <kind>            # source_dataset | bronze_table | gold_table | api_route | page
foz verify                          # everything, before an opus-task PR
foz verify --features <file|dir>    # other maps; repeatable
```

Exit codes: 0 when every item passed or was skipped; 1 when an item failed or
nothing matched the selection; 2 when a feature map is invalid (the message
gives `file:line`) or an option is wrong, such as an unknown `--id`.

Find the IDs your task touches with `git diff main...HEAD -- features/`.
A new source, dataset, API route or page must add its own feature map item in
the same PR.

### Feature map items

Each file is a YAML list. Unknown keys are errors, including inside `expect`.

```yaml
- id: source.<source>.<dataset>
  kind: source_dataset
  run: foz ingest <source> <dataset> --since 2026-11-03 --cassette
  expect: {min_records: 1, unique: [<key>], not_null: [<key>, <field>]}
- id: bronze.<source>.<dataset>
  kind: bronze_table
  source: <source>
  dataset: <dataset>
  run:                                # optional: one command or a list
    - foz ingest <source> <dataset> --since 2026-11-03 --cassette
    - foz load <source> <dataset> --since 2026-11-03
  expect: {min_records: 1, unique: [[<key>, <part>]], not_null: [<key>]}
```

- `source_dataset` runs `run` in-process (it must be
  `foz ingest SOURCE DATASET ...`), then audits the records of the last
  complete run of every partition between `--since` and `--until` in the lake.
- `bronze_table` runs its `foz ingest`/`foz load` commands, then audits the
  whole table `bronze.<source>__<dataset>`, reading fields from `payload`.
- `gold_table` runs its `foz ingest`/`load`/`transform`/`publish` commands,
  then audits the registry table `gold.<dataset>`: `min_records` counts live
  rows (`deleted_at` null), fields are columns, and `row_id` unique and not
  null plus `updated_at` not null are always checked.
- `expect` (all three kinds): `min_records` (default 1) is the least number of
  records or rows; each `unique` entry is a field, unique on its own, or a list
  of fields, unique together; `not_null` fields must be present and not null.
  Fields are top-level keys; a missing field counts as null.
- `api_route` and `page` are accepted and skipped with a warning until T14 and
  T16.
- `{sample.<name>}` in any string comes from `samples.yaml` in the same folder.
- `features/fake.yaml` is test-only: its source is registered only by the test
  suite, so default discovery skips it. Tests pass it with `--features`.

## 3. Report

Fill `.claude/templates/pr-body.md`:

- "Acceptance commands": each command from the task card with output and exit code.
- "`foz verify` summary": the PASS/FAIL table from the run, not the full log.

Do not claim success without the pasted output.
