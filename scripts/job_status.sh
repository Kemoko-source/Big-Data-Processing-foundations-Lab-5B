#!/usr/bin/env bash
# job_status.sh <schema> <stream> <folder> [--threshold S]: is the job running, and is it
# fresh? Prints the process state, the freshness line from jobs/ops/status.py and the last
# batch lines of logs/<stream>.log. Exit code: 0 running and FRESH, 1 STALE, 2 could not
# check, 3 not running, 4 the Spark container itself is down.
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
if [ $# -lt 3 ]; then
    echo "usage: ./scripts/job_status.sh <schema> <stream> <folder> [--threshold S]" >&2
    exit 2
fi
schema="$1" stream="$2" folder="$3"; shift 3
pattern="SparkSubmit.*stream_events\.py.*--stream-name ${stream}( |\$)"

if [ "$(docker inspect -f '{{.State.Running}}' ${KK05B_PROJECT:-kk05b}-spark-1 2>/dev/null)" != true ]; then
    echo "container=DOWN process=NOT_RUNNING: the Spark container ${KK05B_PROJECT:-kk05b}-spark-1 is not running."
    echo "Start it with ./scripts/dc.sh up -d spark, then start the job (runbook section 5)."
    exit 4
fi
if ./scripts/dc.sh exec -T spark pgrep -f "$pattern" > /dev/null; then proc=running; else proc=NOT_RUNNING; fi
echo "process=$proc"
./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/ops/status.py \
    --schema "$schema" --stream "$stream" --folder "$folder" "$@"
rc=$?
if [ -f "logs/${stream}.log" ]; then
    echo "last batches (logs/${stream}.log):"
    grep -E '^# .* (batch [0-9]+:|start:)' "logs/${stream}.log" | tail -3 | sed 's/^/  /'
fi
[ "$proc" = running ] || exit 3
exit $rc
