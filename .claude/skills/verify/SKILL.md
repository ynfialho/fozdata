---
name: verify
description: Prove a Lumescope change works before opening or updating a PR. Runs scripts/check.sh and `lume verify` against the feature maps in features/*.yaml, then pastes the summary into the PR body. Use when finishing a task, when asked to verify, or before /code-review.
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

`lume verify` reads `features/*.yaml`, runs each item, writes screenshots and a
report under `.verify/` (git-ignored) and exits non-zero on any failure.

```sh
lume verify --id <feature id>        # the items your task added or touched
lume verify --kind <kind>            # source_dataset | api_route | page
lume verify                          # everything, before a strong-task PR
```

Find the IDs your task touches with `git diff main...HEAD -- features/`.
A new source, dataset, API route or page must add its own feature map item in
the same PR.

Until `lume verify` exists (task T8), skip this step and write
"not applicable: lume verify not implemented yet" in the PR body.

## 3. Report

Fill `.claude/templates/pr-body.md`:

- "Acceptance commands": each command from the task card with output and exit code.
- "`lume verify` summary": the PASS/FAIL table from the run, not the full log.

Do not claim success without the pasted output.
