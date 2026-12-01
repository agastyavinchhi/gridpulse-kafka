#!/usr/bin/env bash
# Start the producer and all three consumers in the background, logging to logs/.
# Stop them all with:  scripts/stop_pipeline.sh
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PYTHON:-.venv/bin/python}
mkdir -p logs
export PYTHONUNBUFFERED=1
for svc in db_writer load_aggregator anomaly_detector producer; do
  nohup "$PY" -m "pipeline.$svc" > "logs/$svc.log" 2>&1 &
  echo $! > "logs/$svc.pid"
  echo "started $svc (pid $!) -> logs/$svc.log"
done
