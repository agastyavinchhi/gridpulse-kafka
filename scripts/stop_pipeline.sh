#!/usr/bin/env bash
# Stop the producer first, give the consumers a moment to drain, then stop them.
cd "$(dirname "$0")/.."
for svc in producer db_writer load_aggregator anomaly_detector; do
  if [ -f "logs/$svc.pid" ]; then
    kill -TERM "$(cat "logs/$svc.pid")" 2>/dev/null && echo "stopped $svc"
    rm -f "logs/$svc.pid"
    [ "$svc" = producer ] && sleep 3
  fi
done
