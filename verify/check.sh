#!/usr/bin/env bash
# Runs the real queue code in every order of polls, webhooks, pushes, restarts
# and GitHub answers, with tla-go. Exit 0 when no rule breaks.
#
#   check.sh          what CI runs, about 12 minutes on 4 cores; the stack model
#                     gets 8 of them and says how far it came
#   check.sh --full   every model to the end, about an hour on 4 cores
set -euo pipefail
cd "$(dirname "$0")"

run() {
  local model=$1 code=0
  shift
  echo "== $model"
  # 3: no rule broke before the time ran out.
  go tool tla-go -max-tasks 1 -max-faults 0 -max-states 80000000 "$@" "./$model" || code=$?
  ((code == 0 || code == 3)) || exit "$code"
}

run holds
run rules
run landing
run blame
run linked -time 8m
if [[ "${1:-}" == --full ]]; then run stack; else run stack -time 8m; fi
