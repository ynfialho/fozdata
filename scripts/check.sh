#!/usr/bin/env bash
# Single entry point for all verification gates.
# Usage: scripts/check.sh [--fast]
#   --fast  skip pytest and pip-audit, scan staged changes only (pre-commit).
#           CI runs the full script.
set -euo pipefail

cd "$(dirname "$0")/.."

fast=0
case "${1:-}" in
  "") ;;
  --fast) fast=1 ;;
  *)
    echo "usage: $0 [--fast]" >&2
    exit 2
    ;;
esac
if [[ $# -gt 1 ]]; then
  echo "usage: $0 [--fast]" >&2
  exit 2
fi

# Fail if uv.lock is out of date instead of silently rewriting it.
export UV_LOCKED=1

echo "==> ruff check"
uv run ruff check .

echo "==> ruff format --check"
uv run ruff format --check .

echo "==> pyright"
uv run pyright

echo "==> import-linter"
uv run lint-imports --no-cache --no-logo

echo "==> deptry"
for pyproject in packages/foz_*/pyproject.toml sources/*/pyproject.toml; do
  member="$(dirname "$pyproject")"
  src_ignores="$(uv run python scripts/deptry_ignores.py "$pyproject" src)"
  uv run deptry "$member/src" --config "$pyproject" --no-ansi \
    ${src_ignores:+--per-rule-ignores "$src_ignores"}
  if [[ -d "$member/tests" ]]; then
    tests_ignores="$(uv run python scripts/deptry_ignores.py "$pyproject" tests)"
    uv run deptry "$member/tests" --config "$pyproject" --no-ansi \
      --non-dev-dependency-groups test \
      ${tests_ignores:+--per-rule-ignores "$tests_ignores"}
  fi
done

echo "==> semgrep"
scripts/semgrep.sh --config .semgrep --error --quiet

echo "==> sqlfluff"
uv run sqlfluff lint transform/

echo "==> no comments"
uv run python scripts/check_no_comments.py

echo "==> suppression allowlist"
uv run python scripts/check_suppressions.py

echo "==> web lint and types"
if command -v pnpm >/dev/null 2>&1; then
  pnpm --dir web install --frozen-lockfile --silent
  pnpm --dir web lint
  pnpm --dir web typecheck
elif [[ "${CI:-}" == "true" ]]; then
  echo "pnpm is required in CI but was not found" >&2
  exit 1
else
  echo "WARNING: pnpm not installed locally; skipping web checks (CI enforces them)." >&2
fi

if [[ "$fast" -eq 0 ]]; then
  if command -v pnpm >/dev/null 2>&1; then
    echo "==> web tests"
    pnpm --dir web test
  fi

  echo "==> duckdb extensions (setup; tests stay offline)"
  uv run python -m foz_lake.duckdb_extensions

  echo "==> pytest (coverage >= 80%)"
  uv run pytest --cov --cov-fail-under=80

  echo "==> pip-audit"
  req="$(mktemp)"
  trap 'rm -f "$req"' EXIT
  uv export --no-emit-workspace --no-hashes --no-dev -o "$req" >/dev/null
  uv run pip-audit --requirement "$req" --disable-pip --no-deps

  echo "==> pnpm audit"
  if command -v pnpm >/dev/null 2>&1; then
    pnpm --dir web audit --audit-level high
  elif [[ "${CI:-}" == "true" ]]; then
    echo "pnpm is required in CI but was not found" >&2
    exit 1
  else
    echo "WARNING: pnpm not installed locally; skipping pnpm audit (CI enforces it)." >&2
  fi
fi

echo "==> gitleaks"
if command -v gitleaks >/dev/null 2>&1; then
  if [[ "$fast" -eq 1 ]]; then
    gitleaks git --ignore-gitleaks-allow --pre-commit --staged --redact --no-banner .
  else
    gitleaks git --ignore-gitleaks-allow --redact --no-banner .
  fi
elif [[ "${CI:-}" == "true" ]]; then
  echo "gitleaks is required in CI but was not found" >&2
  exit 1
else
  echo "WARNING: gitleaks not installed locally; skipping (CI enforces it)." >&2
fi

echo "All checks passed."
