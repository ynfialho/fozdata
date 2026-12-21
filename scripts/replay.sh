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

load_case() {
  local id="$1"
  local env_file="$cases_dir/$id/case.env"
  if [[ ! -f "$env_file" ]]; then
    echo "unknown case: $id (see scripts/replay.sh list)" >&2
    exit 2
  fi
  # shellcheck source=/dev/null
  source "$env_file"
}

check_label() {
  if [[ ! "$1" =~ ^[a-z0-9][a-z0-9._-]*$ ]]; then
    echo "label must match [a-z0-9][a-z0-9._-]*: $1" >&2
    exit 2
  fi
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
  local ref_files=() py_files=() f
  for f in $REFERENCE_TESTS; do
    ref_files+=("$f")
    if [[ "$f" == *.py ]]; then
      py_files+=("$f")
    fi
  done
  local new_files=() old_files=()
  for f in "${ref_files[@]}"; do
    if git -C "$wt" cat-file -e "HEAD:$f" 2>/dev/null; then
      old_files+=("$f")
    else
      new_files+=("$f")
    fi
  done
  git -C "$wt" checkout "$MERGE" -- "${ref_files[@]}"
  local ref_summary="no python tests"
  if [[ ${#py_files[@]} -gt 0 ]]; then
    local ref_log="$log_dir/$id-reference.log"
    if (cd "$wt" && uv run pytest -q --no-cov -p no:cacheprovider "${py_files[@]}") >"$ref_log" 2>&1; then
      ref_summary="pass"
    else
      ref_summary="fail"
    fi
    local counts
    counts="$(grep -Eo '[0-9]+ (passed|failed|error|errors)' "$ref_log" | paste -sd ' ' - || true)"
    if [[ -n "$counts" ]]; then
      ref_summary="$ref_summary ($counts)"
    fi
  fi
  git -C "$wt" reset -q HEAD -- "${ref_files[@]}"
  if [[ ${#old_files[@]} -gt 0 ]]; then
    git -C "$wt" checkout -q HEAD -- "${old_files[@]}"
  fi
  if [[ ${#new_files[@]} -gt 0 ]]; then
    for f in "${new_files[@]}"; do rm -f "$wt/$f"; done
  fi

  local out="$results_dir/$label.md"
  if [[ ! -f "$out" ]]; then
    {
      echo "# Replay $label"
      echo
      echo "| Case | Model | Acceptance | Reference tests | Files changed | Outside reference | Tokens | Minutes | Note |"
      echo "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"
    } >"$out"
  fi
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
