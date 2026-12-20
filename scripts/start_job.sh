#!/usr/bin/env bash
# start_job.sh <schema> <stream> <folder> [job args...]: start the streaming job in the
# background and return. It keeps running after this terminal closes; its output is appended
# to logs/<stream>.log. Refuses to start a second copy of the same stream.
#   ./scripts/start_job.sh shopper live_v1 /opt/kloudkart/landing/live
# <folder> is the container path. The stream name names the checkpoint
# (checkpoints/<stream>) and the ledger rows: restarting with the same name resumes.
# Exit code: 0 started, 2 usage, 3 this stream is already running (nothing started), 4 the
# Spark container is not running, any other non-zero a step failed (apply_sql, submit).
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
if [ $# -lt 3 ]; then
    echo "usage: ./scripts/start_job.sh <schema> <stream> <folder> [job args...]" >&2
    exit 2
fi
schema="$1" stream="$2" folder="$3"; shift 3
valid_name schema "$schema"
pattern="$(job_pattern "$stream")"
if ! spark_running; then
    echo "the Spark container $KK_SPARK_CONTAINER is not running; start it first:" \
         "./scripts/dc.sh up -d spark (runbook section 5). Nothing started." >&2
    exit 4
fi

if ./scripts/dc.sh exec -T spark pgrep -f "$pattern" > /dev/null; then
    echo "stream $stream is already running; not starting a second copy." >&2
    exit 3
fi
# Tables exist (IF NOT EXISTS: no change). A failure here exits 1, never psql's own code: psql
# exits 3 on a SQL error, which here would mean "already running" and make the supervisor adopt
# a job that does not exist.
./scripts/apply_sql.sh "$schema" > /dev/null ||
    { echo "start_job.sh: the tables of schema $schema could not be created or checked" \
           "(is the database up? ./scripts/dc.sh ps)" >&2; exit 1; }
mkdir -p logs
log="logs/${stream}.log"
echo "# start_job: $(date -u +%Y-%m-%dT%H:%M:%SZ) schema=$schema stream=$stream folder=$folder $*" >> "$log"
nohup ./scripts/submit.sh stream_events.py --folder "$folder" --schema "$schema" \
    --stream-name "$stream" "$@" >> "$log" 2>&1 < /dev/null &
disown
echo "started stream $stream (log: $log). Check it in 30 s: ./scripts/job_status.sh $schema $stream $folder"
