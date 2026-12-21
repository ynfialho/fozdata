## FOZ-<n>: <short title>

Task card: Plane issue `FOZ-<n>`

## Files

One bullet per path, the path in backticks. A folder ends in `/` and a glob is
allowed; either covers what is under it. Copy the card's Files.

- `<path>`
- `<folder>/`

## Authorized additions

A file the PR changes that the card's Files does not list: `path`: reason. A
bullet without a reason fails the `PR files` check. Write "None." if there are
none.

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
