#!/usr/bin/env bash
# Provision one Lumescope environment on Railway from deploy/railway/environment.toml.
# Usage: deploy/railway/provision.sh [--dry-run] [--secrets-stdin] <environment>
#
# Idempotent: creates the environment, the databases, the bucket, the app
# services and the public domains (services with public_domain = true) that are
# missing, renames services listed under
# [environments.<name>].renames, stops the services listed under retired (removes
# their latest deployment and cron schedule, keeps the service), and sets every
# variable whose raw value differs. It never deletes a service, volume or bucket.
# Secrets are set only when missing in Railway; their values come from an
# environment variable of the same name or, with --secrets-stdin, from
# KEY=VALUE lines on stdin, and are never printed. Stdin is read only with that
# flag. With --dry-run it prints what it would
# change and changes nothing. Exits 3 when a secret has no value to set.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
manifest="${LUME_RAILWAY_MANIFEST:-$here/environment.toml}"

dry_run=0
secrets_stdin=0
environment=""
usage="usage: $0 [--dry-run] [--secrets-stdin] <environment>"
for argument in "$@"; do
  case "$argument" in
    --dry-run) dry_run=1 ;;
    --secrets-stdin) secrets_stdin=1 ;;
    -*)
      echo "$usage" >&2
      exit 2
      ;;
    *)
      if [[ -n "$environment" ]]; then
        echo "$usage" >&2
        exit 2
      fi
      environment="$argument"
      ;;
  esac
done
if [[ ! "$environment" =~ ^[a-z][a-z0-9-]*$ ]]; then
  echo "$usage" >&2
  exit 2
fi

plan="$(
  uv run --no-project --quiet --python 3.12 python - "$manifest" "$environment" <<'PY'
import sys
import tomllib

manifest, environment = sys.argv[1], sys.argv[2]
with open(manifest, "rb") as handle:
    config = tomllib.load(handle)
override = config.get("environments", {}).get(environment, {})
print(f"project\t{config['project']}")
for old, new in override.get("renames", {}).items():
    print(f"rename\t{old}\t{new}")
for name in override.get("retired", []):
    print(f"retire\t{name}")
for name, database in config.get("databases", {}).items():
    print(f"database\t{name}\t{database['type']}")
for name, bucket in config.get("buckets", {}).items():
    print(f"bucket\t{name}\t{bucket['region']}")
shared = config.get("app_variables", {})
overrides = override.get("services", {})
for name, service in config.get("services", {}).items():
    print(f"service\t{name}")
    if service.get("public_domain", False):
        print(f"domain\t{name}")
    variables = {
        **(shared if service.get("shared_variables", True) else {}),
        **service.get("variables", {}),
        **overrides.get(name, {}).get("variables", {}),
    }
    for key, value in variables.items():
        if "\t" in str(value) or "\n" in str(value):
            sys.exit(f"{name}.{key}: tabs and newlines are not allowed")
        print(f"variable\t{name}\t{key}\t{value}")
    for key in service.get("secrets", []):
        print(f"secret\t{name}\t{key}")
PY
)"

stdin_lines=""
if [[ "$secrets_stdin" -eq 1 ]]; then
  stdin_lines="$(cat)"
fi

stdin_secret() {
  local line
  while IFS= read -r line; do
    if [[ "${line%%=*}" == "$1" && "$line" == *=* ]]; then
      printf '%s' "${line#*=}"
      return 0
    fi
  done <<<"$stdin_lines"
}

change() {
  if [[ "$dry_run" -eq 1 ]]; then
    echo "would $1"
    return 1
  fi
  echo "$1"
  return 0
}

environment_id() {
  railway environment list --json |
    jq -r --arg name "$environment" '.environments[] | select(.name == $name) | .id'
}

service_names() {
  if [[ -z "$env_id" ]]; then
    return 0
  fi
  railway service list --environment "$environment" --json | jq -r '.[].name'
}

renamed=""

service_id() {
  local name="$1" line
  while IFS= read -r line; do
    if [[ -n "$line" && "${line%%=*}" == "$name" ]]; then
      name="${line#*=}"
    fi
  done <<<"$renamed"
  railway service list --environment "$environment" --json |
    jq -r --arg name "$name" '.[] | select(.name == $name) | .id'
}

has_service() {
  grep -qxF -- "$1" <<<"$services"
}

raw_variables() {
  local service="$1"
  if [[ -z "$env_id" ]] || ! has_service "$service"; then
    echo "{}"
    return 0
  fi
  railway api \
    'query v($p: String!, $e: String!, $s: String!) { variables(projectId: $p, environmentId: $e, serviceId: $s, unrendered: true) }' \
    --variables "$(jq -nc --arg p "$project_id" --arg e "$env_id" --arg s "$(service_id "$service")" '{p: $p, e: $e, s: $s}')" |
    jq -c '.data.variables // {}'
}

project_id="$(railway status --json | jq -r '.id')"
project_name="$(railway status --json | jq -r '.name')"
expected_project="$(awk -F'\t' '$1 == "project" {print $2}' <<<"$plan")"
if [[ "$project_name" != "$expected_project" ]]; then
  echo "the linked Railway project is '$project_name', not '$expected_project'" >&2
  exit 1
fi

env_id="$(environment_id)"
if [[ -z "$env_id" ]]; then
  if change "create environment $environment"; then
    railway environment new "$environment" --json >/dev/null
    env_id="$(environment_id)"
  fi
fi
if [[ -n "$env_id" && "$dry_run" -eq 0 ]]; then
  railway environment link "$environment" >/dev/null
fi
services="$(service_names)"

while IFS=$'\t' read -r kind first second; do
  [[ "$kind" == "rename" ]] || continue
  if has_service "$first" && ! has_service "$second"; then
    if change "rename service $first to $second"; then
      railway api \
        'mutation r($id: String!, $name: String!) { serviceUpdate(id: $id, input: {name: $name}) { id name } }' \
        --variables "$(jq -nc --arg id "$(service_id "$first")" --arg name "$second" '{id: $id, name: $name}')" >/dev/null
    fi
    services="$(printf '%s\n%s' "$services" "$second")"
    if [[ "$dry_run" -eq 1 ]]; then
      renamed="$(printf '%s\n%s=%s' "$renamed" "$second" "$first")"
    fi
  fi
done <<<"$plan"

while IFS=$'\t' read -r kind first second; do
  case "$kind" in
    database)
      if ! has_service "$first" && change "add $second database $first"; then
        railway add --database "$second" --json >/dev/null
      fi
      ;;
    bucket)
      buckets=""
      if [[ -n "$env_id" ]]; then
        buckets="$(railway bucket list --environment "$environment" --json | jq -r '.[].name')"
      fi
      if ! grep -qxF -- "$first" <<<"$buckets" && change "create bucket $first in $second"; then
        railway bucket create "$first" --region "$second" --environment "$environment" --json >/dev/null
      fi
      ;;
    service)
      if ! has_service "$first" && change "add service $first"; then
        railway add --service "$first" --json >/dev/null
      fi
      ;;
  esac
done <<<"$plan"
if [[ "$dry_run" -eq 0 ]]; then
  services="$(service_names)"
fi

while IFS=$'\t' read -r kind first _; do
  [[ "$kind" == "retire" ]] || continue
  has_service "$first" || continue
  retired_id="$(service_id "$first")"
  status="$(railway deployment list --service "$first" --environment "$environment" --json |
    jq -r '.[0].status // "NONE"')"
  case "$status" in
    REMOVED | REMOVING | NONE) ;;
    *)
      if change "stop retired service $first (remove its latest deployment; the service stays)"; then
        railway down --service "$first" --environment "$environment" --yes >/dev/null
      fi
      ;;
  esac
  schedule="$(railway environment config --environment "$environment" --json |
    jq -r --arg id "$retired_id" '.services[$id].deploy.cronSchedule // empty')"
  if [[ -n "$schedule" ]] && change "clear the cron schedule of retired service $first"; then
    railway api \
      'mutation u($s: String!, $e: String!) { serviceInstanceUpdate(serviceId: $s, environmentId: $e, input: {cronSchedule: null}) }' \
      --variables "$(jq -nc --arg s "$retired_id" --arg e "$env_id" '{s: $s, e: $e}')" >/dev/null
  fi
done <<<"$plan"

while IFS=$'\t' read -r kind first _; do
  [[ "$kind" == "domain" ]] || continue
  domains=""
  if has_service "$first"; then
    domains="$(railway domain list --service "$first" --environment "$environment" --json |
      jq -r '.domains[]? | if type == "object" then .domain else . end')"
  fi
  if [[ -z "$domains" ]] && change "add a public domain to service $first"; then
    railway domain --service "$first" --environment "$environment" --json >/dev/null
  fi
done <<<"$plan"

missing=0
current_service=""
current="{}"
while IFS=$'\t' read -r kind service key value; do
  case "$kind" in
    variable | secret) ;;
    *) continue ;;
  esac
  if [[ "$service" != "$current_service" ]]; then
    current_service="$service"
    current="$(raw_variables "$service")"
  fi
  existing="$(jq -r --arg key "$key" '.[$key] // empty' <<<"$current")"
  if [[ "$kind" == "variable" ]]; then
    if [[ "$existing" != "$value" ]] && change "set $service $key=$value"; then
      railway variable set "$key=$value" --service "$service" \
        --environment "$environment" --skip-deploys --json >/dev/null
    fi
    continue
  fi
  if [[ -n "$existing" ]]; then
    continue
  fi
  secret="${!key:-}"
  if [[ -z "$secret" ]]; then
    secret="$(stdin_secret "$key")"
  fi
  if [[ -z "$secret" ]]; then
    echo "missing secret $service $key: pass it as an environment variable or as KEY=VALUE on stdin with --secrets-stdin" >&2
    missing=1
    continue
  fi
  if change "set secret $service $key"; then
    printf '%s' "$secret" | railway variable set "$key" --stdin --service "$service" \
      --environment "$environment" --skip-deploys --json >/dev/null
  fi
done <<<"$plan"

if [[ "$missing" -eq 1 ]]; then
  exit 3
fi
if [[ "$dry_run" -eq 1 ]]; then
  echo "dry run: nothing changed"
else
  echo "environment $environment matches $(basename "$manifest")"
fi
