#!/bin/sh
# Download the failed-job logs of the last N scheduled daily.yml runs on unstable
# into a directory, in the layout tools/parity_harness.py reads.
# Usage: tools/fetch_parity_logs.sh DIR [N]
# The logs are large and stay out of the repository.
set -eu
dir=${1:?usage: fetch_parity_logs.sh DIR [N]}
n=${2:-14}
repo=valkey-io/valkey
mkdir -p "$dir"
gh api "repos/$repo/actions/workflows/daily.yml/runs?event=schedule&branch=unstable&per_page=$n" \
  --jq '.workflow_runs[].id' | while read -r run; do
  [ -f "$dir/jobs-$run.json" ] || gh api "repos/$repo/actions/runs/$run/jobs?per_page=100&filter=latest" --paginate > "$dir/jobs-$run.json"
  gh api "repos/$repo/actions/runs/$run/jobs?per_page=100&filter=latest" --paginate \
    --jq '.jobs[] | select(.conclusion == "failure" or .conclusion == "timed_out") | .id' |
    while read -r job; do
      [ -s "$dir/job-$job.log" ] || gh api "repos/$repo/actions/jobs/$job/logs" > "$dir/job-$job.log"
    done
done
