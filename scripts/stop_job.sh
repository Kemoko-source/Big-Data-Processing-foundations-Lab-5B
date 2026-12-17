#!/usr/bin/env bash
# stop_job.sh <stream>: stop the streaming job of one stream. Sends SIGTERM (Spark stops the
# query; a batch being written is rolled back by PostgreSQL, never half-committed), waits up
# to 60 s, then SIGKILL if it is still there. Safe to run when nothing is running.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
[ $# -eq 1 ] || { echo "usage: ./scripts/stop_job.sh <stream>" >&2; exit 2; }
stream="$1"
pattern="SparkSubmit.*stream_events\.py.*--stream-name ${stream}( |\$)"
running() { ./scripts/dc.sh exec -T spark pgrep -f "$pattern" > /dev/null; }

if ! running; then echo "stream $stream is not running."; exit 0; fi
./scripts/dc.sh exec -T spark pkill -TERM -f "$pattern" || true
for _ in $(seq 1 30); do
    running || { echo "stopped stream $stream at $(date -u +%Y-%m-%dT%H:%M:%SZ)."; exit 0; }
    sleep 2
done
echo "still running after 60 s; sending SIGKILL." >&2
./scripts/dc.sh exec -T spark pkill -KILL -f "$pattern" || true
sleep 2
if running; then echo "could not stop stream $stream." >&2; exit 1; fi
echo "stopped stream $stream (SIGKILL) at $(date -u +%Y-%m-%dT%H:%M:%SZ)."
