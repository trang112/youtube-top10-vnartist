#!/usr/bin/env bash
set -euo pipefail

# Run from the folder that contains this script, wherever cron starts it
cd "$(dirname "$(readlink -f "$0")")" || exit 1
mkdir -p logs

echo "=== Run started at $(date '+%Y-%m-%d %H:%M:%S') ===" >> logs/cron.log

# "|| code=$?" keeps set -e from stopping the script when main.py fails,
# so the finish line below is always written with the real exit code.
code=0
.venv/bin/python3 main.py >> logs/cron.log 2>&1 || code=$?

echo "=== Run finished at $(date '+%Y-%m-%d %H:%M:%S') with code $code ===" >> logs/cron.log
exit "$code"
