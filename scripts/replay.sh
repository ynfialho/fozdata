#!/usr/bin/env bash
# Replay set: rerun merged tasks to measure the delivery system.
# Usage:
#   scripts/replay.sh list
#   scripts/replay.sh prepare <case> [label]   label defaults to today (yyyy-mm-dd)
#   scripts/replay.sh grade <case> <label> [--model M] [--tokens N] [--minutes N] [--note TEXT]
#   scripts/replay.sh oracle <case> <label>   grade the merged solution itself
# Cases live in evals/replay/cases/<case>/ (case.env and card.md).
# Results are appended to evals/replay/results/<label>.md.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cases_dir="$root/evals/replay/cases"
results_dir="$root/evals/replay/results"
main_root="$(git -C "$root" rev-parse --path-format=absolute --git-common-dir)"
main_root="$(dirname "$main_root")"

usage() {
  sed -n '3,9p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

check_name() {
  if [[ ! "$2" =~ ^[a-z0-9][a-z0-9._-]*$ ]]; then
    echo "$1 must match [a-z0-9][a-z0-9._-]*: $2" >&2
    exit 2
  fi
}

load_case() {
  local id="$1"
  check_name case "$id"
  local env_file="$cases_dir/$id/case.env"
  if [[ ! -f "$env_file" ]]; then
    echo "unknown case: $id (see scripts/replay.sh list)" >&2
    exit 2
  fi
  REFERENCE_TESTS=""
  REFERENCE_DESELECT=""
  # shellcheck source=/dev/null
  source "$env_file"
  if [[ -z "${REFERENCE_TESTS//[[:space:]]/}" ]]; then
    echo "case $id has no REFERENCE_TESTS" >&2
    exit 2
  fi
}

check_label() {
  check_name label "$1"
}

ref_wt=""
ref_files=()
ref_old=()
ref_new=()

restore_reference() {
  trap - EXIT INT TERM
  [[ -n "$ref_wt" ]] || return 0
  git -C "$ref_wt" reset -q HEAD -- "${ref_files[@]}"
  if [[ ${#ref_old[@]} -gt 0 ]]; then
    git -C "$ref_wt" checkout -q HEAD -- "${ref_old[@]}"
  fi
  local f
  for f in "${ref_new[@]+"${ref_new[@]}"}"; do rm -f "$ref_wt/$f"; done
  ref_wt=""
}

write_header() {
  local out="$1" label="$2"
  [[ -f "$out" ]] && return 0
  local tmp
  tmp="$(mktemp "$out.XXXXXX")"
  {
    echo "# Replay $label"
    echo
    echo "| Case | Model | Acceptance | Reference tests | Files changed | Outside reference | Tokens | Minutes | Note |"
    echo "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"
  } >"$tmp"
  ln "$tmp" "$out" 2>/dev/null || true
  rm -f "$tmp"
}

worktree_path() {
  echo "$main_root/.claude/worktrees/replay-$1-$2"
}

cmd_list() {
  printf '%-8s %-7s %-8s %s\n' CASE ISSUE MODEL TITLE
  local dir
  for dir in "$cases_dir"/*/; do
    (
      # shellcheck source=/dev/null
      source "$dir/case.env"
      printf '%-8s %-7s %-8s %s\n' "$CASE_ID" "$ISSUE" "$MODEL" "$TITLE"
    )
  done
}

cmd_prepare() {
  [[ $# -eq 1 || $# -eq 2 ]] || usage
  local id="$1" label="${2:-$(date +%Y-%m-%d)}"
  check_label "$label"
  load_case "$id"
  local wt branch
  wt="$(worktree_path "$id" "$label")"
  branch="replay/$id-$label"
  if [[ -e "$wt" ]]; then
    echo "worktree already exists: $wt" >&2
    exit 1
  fi
  git -C "$main_root" worktree add -q -b "$branch" "$wt" "$PARENT"
  echo "case:     $id ($ISSUE, card model $MODEL)"
  echo "label:    $label"
  echo "worktree: $wt"
  echo "branch:   $branch (at parent ${PARENT:0:7})"
  echo "card:     $cases_dir/$id/card.md"
  if [[ -n "${NEEDS:-}" ]]; then
    echo "needs:    $NEEDS"
  fi
}

cmd_grade() {
  [[ $# -ge 2 ]] || usage
  local id="$1" label="$2"
  shift 2
  local model="" tokens="" minutes="" note=""
  while [[ $# -gt 0 ]]; do
    case "$1" in
      --model) model="${2:?}"; shift 2 ;;
      --tokens) tokens="${2:?}"; shift 2 ;;
      --minutes) minutes="${2:?}"; shift 2 ;;
      --note) note="${2:?}"; shift 2 ;;
      *) usage ;;
    esac
  done
  check_label "$label"
  load_case "$id"
  local wt
  wt="$(worktree_path "$id" "$label")"
  if [[ ! -d "$wt" ]]; then
    echo "no worktree for $id/$label; run prepare first" >&2
    exit 1
  fi
  if [[ -n "$(git -C "$wt" status --porcelain)" ]]; then
    echo "worktree has uncommitted changes; the developer must commit first" >&2
    exit 1
  fi
  local head
  head="$(git -C "$wt" rev-parse HEAD)"
  if [[ "$head" == "$(git -C "$wt" rev-parse "$PARENT")" ]]; then
    echo "no commits on top of the parent; nothing to grade" >&2
    exit 1
  fi

  local log_dir="$results_dir/logs/$label"
  mkdir -p "$log_dir"

  local changed reference outside
  changed="$(git -C "$wt" diff --name-only "$PARENT" "$head" | sort)"
  reference="$(git -C "$wt" diff --name-only "$PARENT" "$MERGE" | sort)"
  outside="$(comm -23 <(echo "$changed") <(echo "$reference") | grep -c . || true)"

  echo "==> acceptance: $ACCEPTANCE"
  local acceptance="pass"
  local acc_log="$log_dir/$id-acceptance.log"
  if ! (cd "$wt" && bash -c "$ACCEPTANCE") >"$acc_log" 2>&1; then
    acceptance="fail"
    local failed
    failed="$(grep -Eo '^FAILED [^ ]+' "$acc_log" | sed 's/^FAILED //; s/.*\///' | paste -sd ',' - || true)"
    if [[ -n "$failed" ]]; then
      acceptance="fail: $failed"
    fi
  fi

  echo "==> reference tests from ${MERGE:0:7}"
  local py_files=() deselect=() f
  for f in $REFERENCE_DESELECT; do
    deselect+=(--deselect "$f")
  done
  ref_files=()
  ref_old=()
  ref_new=()
  for f in $REFERENCE_TESTS; do
    ref_files+=("$f")
    if [[ "$f" == *.py ]]; then
      py_files+=("$f")
    fi
  done
  for f in "${ref_files[@]}"; do
    if git -C "$wt" cat-file -e "HEAD:$f" 2>/dev/null; then
      ref_old+=("$f")
    else
      ref_new+=("$f")
    fi
  done
  ref_wt="$wt"
  trap restore_reference EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  git -C "$wt" checkout "$MERGE" -- "${ref_files[@]}"
  local ref_summary="no python tests"
  if [[ ${#py_files[@]} -gt 0 ]]; then
    local ref_log="$log_dir/$id-reference.log"
    if (cd "$wt" && CI=true uv run pytest -q --no-cov -p no:cacheprovider "${deselect[@]+"${deselect[@]}"}" "${py_files[@]}") >"$ref_log" 2>&1; then
      ref_summary="pass"
    else
      ref_summary="fail"
    fi
    local counts
    counts="$(grep -Eo '[0-9]+ (passed|failed|skipped|deselected|error|errors)' "$ref_log" | paste -sd ' ' - || true)"
    if [[ -n "$counts" ]]; then
      ref_summary="$ref_summary ($counts)"
    fi
  fi
  restore_reference

  local out="$results_dir/$label.md"
  write_header "$out" "$label"
  local n_changed
  n_changed="$(echo "$changed" | grep -c . || true)"
  local row="| $id | ${model:-$MODEL} | $acceptance | $ref_summary | $n_changed | $outside | ${tokens:--} | ${minutes:--} | ${note:--} |"
  echo "$row" >>"$out"
  echo "$row"
  echo "logs: $log_dir"
}

cmd_oracle() {
  [[ $# -eq 2 ]] || usage
  local id="$1" label="$2"
  check_label "$label"
  load_case "$id"
  cmd_prepare "$id" "$label"
  git -C "$(worktree_path "$id" "$label")" cherry-pick "$MERGE" >/dev/null
  cmd_grade "$id" "$label" --model oracle --note "merged solution"
}

[[ $# -ge 1 ]] || usage
sub="$1"
shift
case "$sub" in
  list) cmd_list ;;
  prepare) cmd_prepare "$@" ;;
  grade) cmd_grade "$@" ;;
  oracle) cmd_oracle "$@" ;;
  *) usage ;;
esac
