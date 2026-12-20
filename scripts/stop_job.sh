#!/usr/bin/env bash
# stop_job.sh <stream>: stop the streaming job of one stream. Sends SIGTERM (Spark stops the
# query; a batch being written is rolled back by PostgreSQL, never half-committed), waits up
# to 60 s, then SIGKILL if it is still there. Safe to run when nothing is running.
# It first writes logs/stop_requested_<stream>, so a supervisor of the stream does not restart it.
# Exit code: 0 stopped (or it was not running), 1 could not stop it, 2 usage, 4 the Spark
# container is not running (so the job cannot be running either; the stop request is written).
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
[ $# -eq 1 ] || { echo "usage: ./scripts/stop_job.sh <stream>" >&2; exit 2; }
stream="$1"
# Record that this stop was asked for, before anything is signalled, so a supervisor
# (scripts/supervise.sh) does not restart the job (runbook section 11). Harmless without one.
mkdir -p logs
echo "$(date -u +%s) $(date -u +%Y-%m-%dT%H:%M:%SZ) ${STOP_BY:-stop_job.sh}" > "logs/stop_requested_${stream}"
pattern="$(job_pattern "$stream")"
running() { ./scripts/dc.sh exec -T spark pgrep -f "$pattern" > /dev/null; }

if ! spark_running; then
    echo "the Spark container $KK_SPARK_CONTAINER is not running, so stream $stream is not running."
    exit 4
fi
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
