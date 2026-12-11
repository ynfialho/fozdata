## T<n> — <short title>

Task card: <link to the card in the implementation plan>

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

## `lume verify` summary

```text
$ lume verify --id <feature id>
<id>   PASS   ...
exit 0
```

Write "not applicable: <reason>" if the task adds no feature map item.
