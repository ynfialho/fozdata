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

Requires Python 3.12 and uv. `gitleaks` must be installed to run the secret
scan locally; it is skipped with a warning when missing, but CI requires it.
