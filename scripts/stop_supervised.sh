#!/usr/bin/env bash
# stop_supervised.sh <stream> [--leave-job-running]: stop a supervised stream on purpose.
#   default: stop the job with stop_job.sh (which records the stop as asked for), then wait
#            for the supervisor to see it and exit without restarting.
#   --leave-job-running: stop only the supervisor; the job keeps running, unsupervised.
# Safe to run when nothing is running.
# Exit code: 0 stopped (or nothing was running), 1 could not stop, 2 usage.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
if [ $# -lt 1 ] || [ $# -gt 2 ] || { [ $# -eq 2 ] && [ "$2" != --leave-job-running ]; }; then
    echo "usage: ./scripts/stop_supervised.sh <stream> [--leave-job-running]" >&2
    exit 2
fi
stream="$1"
pidfile="logs/supervisor_${stream}.pid"
pid="$(cat "$pidfile" 2>/dev/null || true)"
alive() { [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; }
wait_gone() {   # $1 seconds
    local i
    for i in $(seq 1 "$1"); do alive || return 0; sleep 1; done
    ! alive
}

if [ $# -eq 2 ]; then
    if ! alive; then echo "no supervisor running for stream $stream."; exit 0; fi
    kill -TERM "$pid"
    if wait_gone 15; then
        echo "supervisor of stream $stream stopped (pid $pid); the job is left as it is, unsupervised."
        exit 0
    fi
    echo "the supervisor (pid $pid) is still running after 15 s." >&2; exit 1
fi

STOP_BY=stop_supervised.sh "$BASH" ./scripts/stop_job.sh "$stream"   # writes the stop request first
if ! alive; then echo "no supervisor was running for stream $stream."; exit 0; fi
# The supervisor looks every SUP_POLL_S (10 s) and confirms 3 s later.
if wait_gone 45; then
    echo "supervisor of stream $stream saw the stop and exited without restarting:"
    tail -1 "logs/supervisor_${stream}.log" | sed 's/^/  /'
    exit 0
fi
echo "the supervisor (pid $pid) has not exited after 45 s; stopping it and checking the job again." >&2
kill -TERM "$pid" 2>/dev/null || true
wait_gone 15 || { echo "could not stop the supervisor (pid $pid)." >&2; exit 1; }
STOP_BY=stop_supervised.sh "$BASH" ./scripts/stop_job.sh "$stream"   # in case it had just restarted it
