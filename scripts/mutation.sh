#!/usr/bin/env bash
# Mutation testing for lume_http (slow; not part of scripts/check.sh).
# Usage: scripts/mutation.sh [mutmut run args...]
#
# mutmut 3 reads [tool.mutmut] from pyproject.toml and only understands source
# trees at ./src, so the package and its tests are staged into .mutation/ with
# that layout. Results: `cd .mutation && ../.venv/bin/mutmut results`.
set -euo pipefail

cd "$(dirname "$0")/.."
root="$(pwd)"
stage="$root/.mutation"

rm -rf "$stage"
mkdir -p "$stage/src" "$stage/tests/cassettes"
cp -R packages/lume_http/src/lume_http "$stage/src/lume_http"
cp packages/lume_http/tests/*.py "$stage/tests/"
cp -R tests/cassettes/lume_http "$stage/tests/cassettes/lume_http"
cp .env.example "$stage/.env.example"

cat > "$stage/pyproject.toml" <<'TOML'
[tool.pytest.ini_options]
addopts = "--import-mode=importlib --record-mode=none --block-network --allowed-hosts=127.0.0.1,::1,localhost"

[tool.mutmut]
source_paths = ["src/lume_http/"]
pytest_add_cli_args_test_selection = ["tests/"]
pytest_add_cli_args = ["--no-cov", "-p", "no:cacheprovider"]
TOML

cd "$stage"
"$root/.venv/bin/mutmut" run "$@"
"$root/.venv/bin/mutmut" results
