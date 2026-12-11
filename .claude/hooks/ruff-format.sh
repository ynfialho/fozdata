#!/usr/bin/env bash
set -u

payload=$(cat)
file=$(printf '%s' "$payload" | python3 -c 'import json, sys
try:
    print(json.load(sys.stdin).get("tool_input", {}).get("file_path", ""))
except Exception:
    print("")')

case "$file" in
  *.py | *.pyi) ;;
  *) exit 0 ;;
esac

[ -f "$file" ] || exit 0

cd "${CLAUDE_PROJECT_DIR:-.}" && uv run --quiet ruff format --quiet -- "$file" >/dev/null 2>&1
exit 0
