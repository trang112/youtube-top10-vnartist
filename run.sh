#!/usr/bin/env bash
set -euo pipefail

# Run from the folder that contains this script, wherever cron starts it
cd "$(dirname "$(readlink -f "$0")")" || exit 1
mkdir -p logs

# --catch-up (used by anacron): run only if no run has succeeded today, i.e.
# cron's run was missed because the machine was off or asleep.
if [[ "${1:-}" == "--catch-up" ]]; then
  if [[ -f logs/last_success && "$(date -r logs/last_success +%F)" == "$(date +%F)" ]]; then
    exit 0
  fi
  echo "=== Catch-up: no successful run yet today ===" >> logs/cron.log
fi

# Never two runs at the same time (cron and anacron can start together):
# two concurrent MERGEs could insert the same new comments twice.
exec 9> logs/run.lock
if ! flock -n 9; then
  echo "=== $(date '+%Y-%m-%d %H:%M:%S') another run is still going, skipped ===" >> logs/cron.log
  exit 0
fi

echo "=== Run started at $(date '+%Y-%m-%d %H:%M:%S') ===" >> logs/cron.log

# "|| code=$?" keeps set -e from stopping the script when main.py fails,
# so the finish line below is always written with the real exit code.
code=0
.venv/bin/python3 main.py >> logs/cron.log 2>&1 || code=$?

if [[ "$code" -eq 0 ]]; then
  touch logs/last_success
fi
echo "=== Run finished at $(date '+%Y-%m-%d %H:%M:%S') with code $code ===" >> logs/cron.log
exit "$code"
