#!/usr/bin/env bash
# start_job.sh <schema> <stream> <folder> [job args...]: start the streaming job in the
# background and return. It keeps running after this terminal closes; its output is appended
# to logs/<stream>.log. Refuses to start a second copy of the same stream.
#   ./scripts/start_job.sh shopper live_v1 /opt/kloudkart/landing/live
# <folder> is the container path. The stream name names the checkpoint
# (checkpoints/<stream>) and the ledger rows: restarting with the same name resumes.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
if [ $# -lt 3 ]; then
    echo "usage: ./scripts/start_job.sh <schema> <stream> <folder> [job args...]" >&2
    exit 2
fi
schema="$1" stream="$2" folder="$3"; shift 3
pattern="SparkSubmit.*stream_events\.py.*--stream-name ${stream}( |\$)"
if [ "$(docker inspect -f '{{.State.Running}}' ${KK05B_PROJECT:-kk05b}-spark-1 2>/dev/null)" != true ]; then
    echo "the Spark container ${KK05B_PROJECT:-kk05b}-spark-1 is not running; start it first:" \
         "./scripts/dc.sh up -d spark (runbook section 5). Nothing started." >&2
    exit 4
fi

if ./scripts/dc.sh exec -T spark pgrep -f "$pattern" > /dev/null; then
    echo "stream $stream is already running; not starting a second copy." >&2
    exit 1
fi
./scripts/apply_sql.sh "$schema" > /dev/null          # tables exist (IF NOT EXISTS: no change)
mkdir -p logs
log="logs/${stream}.log"
echo "# start_job: $(date -u +%Y-%m-%dT%H:%M:%SZ) schema=$schema stream=$stream folder=$folder $*" >> "$log"
nohup ./scripts/submit.sh stream_events.py --folder "$folder" --schema "$schema" \
    --stream-name "$stream" "$@" >> "$log" 2>&1 < /dev/null &
disown
echo "started stream $stream (log: $log). Check it in 30 s: ./scripts/job_status.sh $schema $stream $folder"
