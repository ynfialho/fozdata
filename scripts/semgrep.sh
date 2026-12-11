#!/usr/bin/env bash
# Run the pinned semgrep through uvx, with telemetry and version checks off.
# semgrep is not a workspace dev dependency because its pinned dependency tree
# (starlette, uvicorn, opentelemetry, ...) would constrain the workspace lock.
# Usage: scripts/semgrep.sh [semgrep args...]
set -euo pipefail

SEMGREP_VERSION="1.189.0"

export SEMGREP_SEND_METRICS=off
export SEMGREP_ENABLE_VERSION_CHECK=0
exec uvx --quiet "semgrep==${SEMGREP_VERSION}" --metrics=off --disable-version-check "$@"
