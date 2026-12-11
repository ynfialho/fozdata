---
name: run-playbook
description: Pick and execute a parameterized playbook from .claude/playbooks/ (for example add-source) for repeatable Lumescope work such as adding a source or dataset. Use when a task card names a playbook, or when asked to add a source, dataset, gold dataset, SEO page or backfill.
---

# Run a playbook

## 1. Choose

```sh
ls .claude/playbooks/
```

Pick the playbook whose name matches the job. `_template.md` is not runnable.
If the task card names a playbook, use that one. If none fits, stop and use
the `write-playbook` skill instead of improvising.

## 2. Bind params

Read the playbook's **Params** table. Take each value from the task card or the
user. Ask when a value is missing; never invent upstream URLs, rates, licenses
or keys. Write the bound values at the top of your working notes, for example
`source=acme_weather datasets=[daily_readings]`.

## 3. Preconditions

Run every command in **Preconditions**, substituting the params. If any fails,
stop and report which one and its output.

## 4. Steps

Execute **Steps** in order. After each step run its confirm command before
moving on. If a confirm fails, fix the step; if it fails twice for the same
reason, stop and report. Do not change files the steps do not name.

## 5. Proof and done

Run the commands under **Proof** (usually through the `verify` skill) and tick
every item in **Done when**. Paste the proof into the PR body using
`.claude/templates/pr-body.md`.

## 6. Fix the playbook

If a step was wrong or missing for this run, correct the playbook in the same
PR, keeping it generic (real names only in examples).
