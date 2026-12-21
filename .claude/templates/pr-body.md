## FOZ-<n>: <short title>

Task card: Plane issue `FOZ-<n>`

## Files

<!-- The card's Files, one bullet per path (see `.claude/skills/deliver/SKILL.md`). -->

- `<path>`
- `<new path>` (new)
- `<folder>/`

## Authorized additions

<!-- Files the PR changes that the card's Files does not list. The reason after
the colon is mandatory. Delete the bullet when there are none. -->

- `<path>`: why the task needed it

## What changed

- `<path>`: what it does and why, in one line.
- Decisions the card left open, and the choice made.

## Acceptance commands

Every command from the card's Acceptance list, with its output and exit code.

```text
$ scripts/check.sh
...
All checks passed.
exit 0
```

## `foz verify` summary

```text
$ foz verify --id <feature id>
<id>   PASS   ...
exit 0
```

Write "not applicable: <reason>" if the task adds no feature map item.
