# Lumescope

Public-data platform. Python monorepo managed with [uv](https://docs.astral.sh/uv/).

## Layout

- `packages/` shared libraries (e.g. `lume_common`)
- `sources/` one package per data source
- `scripts/check.sh` every verification gate in one command

## Development

```sh
uv sync
scripts/check.sh          # full: ruff, pyright, pytest (>=80% coverage), pip-audit, gitleaks
scripts/check.sh --fast   # same without pytest (used by pre-commit)
uv run pre-commit install # optional: run the fast checks on every commit
```

Mutation testing of `lume_http` is slow and not part of `check.sh`:

```sh
scripts/mutation.sh   # stages the package in .mutation/, runs mutmut 3, prints survivors
```

HTTP tests run without network: `uv run pytest packages/lume_http --block-network`.
Cassettes live in `tests/cassettes/lume_http/`; pytest runs with
`--record-mode=none`, so to record one pass `--record-mode=once` for that test.

Requires Python 3.12 and uv. `gitleaks` must be installed to run the secret
scan locally; it is skipped with a warning when missing, but CI requires it.
