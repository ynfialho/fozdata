#!/usr/bin/env bash
# Sourced by the Nightly workflow: issue helpers for the per-source reports.
# Needs gh and, in the environment, GH_TOKEN. Not meant to be executed.

label=source-broken
run_url="${GITHUB_SERVER_URL:-}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-}"

find_issue() {
  gh issue list --label "$label" --state open --limit 200 \
    --json number,title \
    --jq "[.[] | select(.title == \"$1\")][0].number // empty"
}

close_issue() {
  local title existing
  for title in "Source broken: $1" "Nightly cancelled while verifying $1"; do
    existing=$(find_issue "$title")
    if [[ -n "$existing" ]]; then
      gh issue close "$existing" \
        --comment "The nightly live verification of \`$1\` passed again: ${run_url}"
    fi
  done
}

open_or_comment_issue() {
  local title=$1 body=$2 existing
  if ! gh label list --search "$label" --json name --jq '.[].name' | grep -qx "$label"; then
    gh label create "$label" --color B60205 \
      --description "A real source changed format or went down"
  fi
  existing=$(find_issue "$title")
  if [[ -n "$existing" ]]; then
    gh issue comment "$existing" --body-file "$body"
  else
    gh issue create --title "$title" --label "$label" --body-file "$body"
  fi
}

report_issue() {
  local name=$1 folder=$2 body
  body="$folder/issue.md"
  {
    echo "The nightly live verification of \`${name}\` failed."
    echo
    echo "Run: ${run_url}"
    echo
    cat "$folder/report.md"
  } > "$body"
  open_or_comment_issue "Source broken: ${name}" "$body"
}

write_interrupted_report() {
  local headline=$1 folder=$2 marker='#'
  if [[ -s "$folder/report.md" ]]; then
    marker='##'
    echo >> "$folder/report.md"
  fi
  {
    echo "${marker} ${headline}"
    echo
    echo 'End of the log:'
    echo
    echo '```'
    if [[ -f "$folder/output.txt" ]]; then
      tail -n 40 "$folder/output.txt"
    else
      echo '(no output was captured)'
    fi
    echo '```'
  } >> "$folder/report.md"
}

write_timeout_report() {
  write_interrupted_report "Source timed out after $2 min" "$1"
}

report_cancelled() {
  local verify_dir=$1 name folder body
  if [[ ! -s "$verify_dir/current" ]]; then
    echo "no source was running when the job was cancelled"
    return 0
  fi
  name=$(< "$verify_dir/current")
  folder="$verify_dir/$name"
  echo "job cancelled while verifying ${name}"
  write_interrupted_report "Job cancelled while this source was running" "$folder"
  body="$folder/issue.md"
  {
    echo "The nightly run was cancelled while verifying \`${name}\`."
    echo "This is not a verification failure: the source may be hung, or the job hit its time limit."
    echo
    echo "Run: ${run_url}"
    echo
    cat "$folder/report.md"
  } > "$body"
  if [[ -n "$(find_issue "Source broken: ${name}")" ]]; then
    open_or_comment_issue "Source broken: ${name}" "$body"
  else
    open_or_comment_issue "Nightly cancelled while verifying ${name}" "$body"
  fi
  rm -f "$verify_dir/current"
}
