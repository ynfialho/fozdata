---
name: write-playbook
description: Create a new playbook in .claude/playbooks/ from _template.md, turning a repeatable Lumescope task into parameterized steps any agent can follow. Use when a task card says a playbook is born in that task, or when the same multi-step change has been done by hand twice.
---

# Write a playbook

## 1. Start from the template

```sh
cp .claude/playbooks/_template.md .claude/playbooks/<verb-object>.md
```

Name it `<verb>-<object>.md` in English kebab-case (`add-dataset`, `backfill`).
Check `ls .claude/playbooks/` first so you do not duplicate an existing one.

## 2. Fill the five sections

Keep exactly these sections, in this order:

1. **Params**: table of name, type, example, notes. Every variable part of the
   job is a param; nothing source-specific is hard-coded.
2. **Preconditions**: shell commands that must pass before step 1
   (clean tree, `scripts/check.sh --fast`, required files exist).
3. **Steps**: numbered; each names the file it creates or changes and a
   `Confirm:` command with its expected result.
4. **Proof**: what `lume verify` (or the acceptance command) must show.
5. **Done when**: checklist, always including `scripts/check.sh` exit 0 and the
   list of paths allowed to change.

## 3. Rules

- Generic: real source, dataset or route names appear only in examples, and
  examples say they are examples.
- Every step is verifiable by a command; no "make sure it looks right".
- Reference contracts and commands from the plan and `.claude/CLAUDE.md`
  instead of restating them.
- English only.

## 4. Prove it

Run the new playbook once with real params through the `run-playbook` skill in
the same PR, and fix any step that did not work as written.
