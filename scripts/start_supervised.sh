#!/usr/bin/env bash
# start_supervised.sh <schema> <stream> <folder> [job args...]: start the streaming job under a
# supervisor that restarts it after an unexpected stop (scripts/supervise.sh, rules in
# jobs/ops/supervisor_rules.py). Same arguments as start_job.sh. Returns once the job is
# started; the supervisor keeps running in the background after this terminal closes.
#   ./scripts/start_supervised.sh shopper live_v1 /opt/kloudkart/landing/live
# If the job is already running (started with start_job.sh), the supervisor adopts it.
# Stop both with ./scripts/stop_supervised.sh <stream>. Log: logs/supervisor_<stream>.log.
# Settings, from the environment: SUP_POLL_S=10 SUP_BACKOFF_S=10 SUP_MAX_RESTARTS=3
# SUP_WINDOW_S=900 (see supervise.sh). Needs Python 3.8+ on the host (python3, python or py).
# Exit code: 0 started or adopted, 1 a supervisor for this stream is already running or the
# first start failed, 2 usage, 4 the Spark container is not running, 5 no host Python 3.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
if [ $# -lt 3 ]; then
    echo "usage: ./scripts/start_supervised.sh <schema> <stream> <folder> [job args...]" >&2
    exit 2
fi
stream="$2"
log="logs/supervisor_${stream}.log"
pidfile="logs/supervisor_${stream}.pid"

# Host Python 3.8+. On Windows "python3" can be the Microsoft Store stub, which fails: skip it.
py=""
for c in python3 python py; do
    if command -v "$c" > /dev/null 2>&1 &&
       "$c" -c 'import sys; sys.exit(sys.version_info < (3, 8))' > /dev/null 2>&1; then
        py="$c"; break
    fi
done
if [ -z "$py" ]; then
    echo "no Python 3.8+ found on the host (tried python3, python, py); the supervisor needs it." >&2
    exit 5
fi
"$py" jobs/ops/supervisor_rules.py decide --now 1 --since 0 --container running > /dev/null

if [ "$(docker inspect -f '{{.State.Running}}' ${KK05B_PROJECT:-kk05b}-spark-1 2>/dev/null)" != true ]; then
    echo "the Spark container ${KK05B_PROJECT:-kk05b}-spark-1 is not running; start it first:" \
         "./scripts/dc.sh up -d spark (runbook section 5). Nothing started." >&2
    exit 4
fi
old="$(cat "$pidfile" 2>/dev/null || true)"
if [ -n "$old" ] && kill -0 "$old" 2>/dev/null; then
    echo "a supervisor for stream $stream is already running (pid $old); not starting a second." >&2
    exit 1
fi

mkdir -p logs
before=0; [ -f "$log" ] && before=$(wc -l < "$log")
KK_PY="$py" nohup "$BASH" ./scripts/supervise.sh "$@" >> "$log" 2>&1 < /dev/null &
disown
# Wait for the first start (start_job.sh: a few seconds) and the start grace (20 s).
for _ in $(seq 1 45); do
    sleep 2
    new="$(tail -n +"$((before + 1))" "$log" 2>/dev/null || true)"
    if grep -qE '^[^ ]+ (STARTED|ADOPT|START_FAILED|REFUSED) ' <<< "$new"; then break; fi
done
grep -E '^[^ ]+ [A-Z_]+ ' <<< "$new" | sed 's/^/  /'
if grep -qE '^[^ ]+ (STARTED|ADOPT) ' <<< "$new"; then
    echo "supervisor running for stream $stream (log: $log)." \
         "Check it: ./scripts/job_status.sh $1 $stream $3"
    exit 0
fi
if grep -qE '^[^ ]+ START_FAILED ' <<< "$new"; then
    echo "the first start failed; the supervisor keeps going by its rules (see $log)." >&2
else
    echo "the supervisor did not report a start; see $log" >&2
fi
exit 1
