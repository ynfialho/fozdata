#!/usr/bin/env bash
# Single entry point for all verification gates.
# Usage: scripts/check.sh [--fast]
#   --fast  skip pytest (used by pre-commit); CI runs the full script.
set -euo pipefail

cd "$(dirname "$0")/.."

fast=0
if [[ "${1:-}" == "--fast" ]]; then
  fast=1
fi

echo "==> ruff check"
uv run ruff check .

echo "==> ruff format --check"
uv run ruff format --check .

echo "==> pyright"
uv run pyright

if [[ "$fast" -eq 0 ]]; then
  echo "==> pytest (coverage >= 80%)"
  uv run pytest --cov --cov-fail-under=80
fi

echo "==> pip-audit"
req="$(mktemp)"
trap 'rm -f "$req"' EXIT
uv export --frozen --no-hashes --no-dev -o "$req" >/dev/null
# Audit locked runtime dependencies (empty file is fine at this stage).
uv run pip-audit --requirement "$req" --disable-pip --no-deps || {
  echo "pip-audit failed" >&2
  exit 1
}

echo "==> gitleaks"
if command -v gitleaks >/dev/null 2>&1; then
  gitleaks detect --source . --no-banner --redact
elif [[ "${CI:-}" == "true" ]]; then
  echo "gitleaks is required in CI but was not found" >&2
  exit 1
else
  echo "WARNING: gitleaks not installed locally; skipping (CI enforces it)." >&2
fi

echo "All checks passed."
