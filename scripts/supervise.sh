#!/usr/bin/env bash
# supervise.sh <schema> <stream> <folder> [job args...]: the job supervisor's loop, for one
# stream. Do not run it directly: ./scripts/start_supervised.sh starts it in the background and
# stops it with ./scripts/stop_supervised.sh. It runs on the host, like start_job.sh.
#
# It starts the job with start_job.sh (or adopts it if it is already running), then checks
# every SUP_POLL_S seconds that the job's process is there. When it is not, the rules in
# jobs/ops/supervisor_rules.py decide: STOP (an operator asked: stop_job.sh wrote
# logs/stop_requested_<stream>), RESTART, CONTAINER_UP (bring the Spark container up, then
# restart), GIVE_UP (crash loop), STAND_DOWN (container removed) or WAIT (Docker not answering).
# A restart always uses the same stream name, so it resumes from the checkpoint.
# One line per decision, with the UTC time and the reason, in logs/supervisor_<stream>.log.
# Lock: logs/supervisor_<stream>.pid; a second supervisor for the same stream is refused.
#
# Settings (environment; defaults are a starting point): SUP_POLL_S=10 SUP_BACKOFF_S=10
# SUP_MAX_RESTARTS=3 SUP_WINDOW_S=900 SUP_START_GRACE_S=20 SUP_CONTAINER_WAIT_S=90
# SUP_STOP_ENFORCE_S=75. KK_PY is the host Python 3 (set by start_supervised.sh).
#
# No -e on purpose: a failed check must be logged and retried, not end the supervisor silently.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
if [ $# -lt 3 ]; then
    echo "usage: ./scripts/supervise.sh <schema> <stream> <folder> [job args...]" \
         "(start it with ./scripts/start_supervised.sh)" >&2
    exit 2
fi
schema="$1" stream="$2" folder="$3"; shift 3
job_args=("$@")
py="${KK_PY:-}"
if [ -z "$py" ]; then
    echo "KK_PY is not set; start the supervisor with ./scripts/start_supervised.sh" >&2; exit 5
fi
poll="${SUP_POLL_S:-10}" backoff="${SUP_BACKOFF_S:-10}" max_restarts="${SUP_MAX_RESTARTS:-3}"
window="${SUP_WINDOW_S:-900}" grace="${SUP_START_GRACE_S:-20}"
container_wait="${SUP_CONTAINER_WAIT_S:-90}" enforce="${SUP_STOP_ENFORCE_S:-75}"
container="$KK_SPARK_CONTAINER"
pattern="$(job_pattern "$stream")"   # the same as start_job.sh
mkdir -p logs
log="logs/supervisor_${stream}.log"
pidfile="logs/supervisor_${stream}.pid"
marker="logs/stop_requested_${stream}"   # written by stop_job.sh: "<epoch> <UTC> <who>"

now() { date -u +%s; }
say() { echo "$(date -u +%Y-%m-%dT%H:%M:%SZ) $*" >> "$log"; }   # one line per decision
quote() { sed 's/^/    | /' >> "$log"; }                       # output of the scripts it runs

# ---- lock: one supervisor per stream --------------------------------------------------------
pid_alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }
take_lock() { ( set -C; echo "$$" > "$pidfile" ) 2>/dev/null; }
if ! take_lock; then
    sleep 1                                   # the other one may be writing its pid right now
    old="$(cat "$pidfile" 2>/dev/null || true)"
    if pid_alive "$old"; then
        say "REFUSED stream=$stream: a supervisor is already running for it (pid $old); not starting a second"
        echo "a supervisor for stream $stream is already running (pid $old); not starting a second." >&2
        exit 1
    fi
    say "TAKEOVER stream=$stream: lock left by pid ${old:-unknown}, which is gone (killed?); taking it over"
    rm -f "$pidfile"
    if ! take_lock; then
        say "REFUSED stream=$stream: another supervisor took the lock first"
        exit 1
    fi
fi
release() { [ "$(cat "$pidfile" 2>/dev/null)" = "$$" ] && rm -f "$pidfile"; }
trap release EXIT
trap 'say "SUPERVISOR_STOPPED stream=$stream: the supervisor was told to stop (signal); the job is left as it is, nothing restarts it now"; exit 0' TERM INT

# ---- observations ----------------------------------------------------------------------------
container_state() {   # running | stopped | missing | unknown
    local s
    if s="$(docker inspect -f '{{.State.Running}}' "$container" 2>/dev/null)"; then
        [ "$s" = true ] && echo running || echo stopped
    elif docker info > /dev/null 2>&1; then
        echo missing
    else
        echo unknown
    fi
}
job_running() {       # the job's process is in the Spark container
    [ "$(container_state)" = running ] &&
        ./scripts/dc.sh exec -T spark pgrep -f "$pattern" > /dev/null 2>&1
}
stop_requested_at() { # epoch of a stop request made since this supervisor started, else empty
    local t=""
    [ -f "$marker" ] && read -r t _ < "$marker"
    case "$t" in ''|*[!0-9]*) return 0 ;; esac
    [ "$t" -ge "$since" ] && echo "$t"
    return 0
}
pause() { sleep "$1" & wait $!; }   # so TERM is handled at once, not after the sleep

# ---- actions ---------------------------------------------------------------------------------
action="" wait_s="" reason=""
decide() {            # sets action, wait_s, reason from jobs/ops/supervisor_rules.py
    local cs out req
    cs="$(container_state)"; req="$(stop_requested_at)"
    if ! out="$("$py" jobs/ops/supervisor_rules.py decide --now "$(now)" --since "$since" \
            --container "$cs" ${req:+--stop-requested-at "$req"} --restarts "$restarts" \
            --backoff "$backoff" --max-restarts "$max_restarts" --window "$window" 2>&1)"; then
        action=ERROR wait_s=0 reason="the rules could not be run: ${out//$'\n'/ }"
        return
    fi
    out="${out//$'\r'/}"                       # Windows Python ends lines with CR LF
    IFS=$'\t' read -r action wait_s reason <<< "$out"
    reason="(container $cs) $reason"
}
start_job() {         # $1: first | restart. Logs STARTED, ADOPT or START_FAILED
    local rc
    "$BASH" ./scripts/start_job.sh "$schema" "$stream" "$folder" ${job_args[@]+"${job_args[@]}"} 2>&1 | quote
    rc=${PIPESTATUS[0]}
    case "$rc" in        # start_job.sh exit codes: 0 started, 3 already running, 4 no container
        0) say "STARTED stream=$stream ($1): start_job.sh started it under the same stream name; it resumes from its checkpoint" ;;
        3) say "ADOPT stream=$stream ($1): start_job.sh found it already running (someone else started it); supervising that copy, not starting another" ;;
        4) say "START_FAILED stream=$stream ($1): start_job.sh exit 4: the Spark container is not running; the next check decides" ;;
        *) say "START_FAILED stream=$stream ($1): start_job.sh exit $rc: it failed before starting the job (its output is above; for example the database did not answer); the next check decides" ;;
    esac
    pause "$grace"    # let the driver's process appear before the next check
}
container_up() {
    local i
    ./scripts/dc.sh up -d spark 2>&1 | quote
    for i in $(seq 1 $(( (container_wait + 1) / 2 ))); do
        [ "$(container_state)" = running ] && return 0
        sleep 2
    done
    return 1
}

# ---- main loop -------------------------------------------------------------------------------
since="$(now)"
restarts=""            # epoch times of the restarts this supervisor attempted
say "SUPERVISING stream=$stream schema=$schema folder=$folder pid=$$: check every ${poll} s, back-off ${backoff} s, give up after ${max_restarts} restarts within ${window} s"
if job_running; then
    say "ADOPT stream=$stream (first): already running; supervising it, not starting a second copy"
else
    start_job first
fi

while true; do
    pause "$poll"
    req="$(stop_requested_at)"
    if job_running; then
        # A stop was asked for but the job is still there: normally stop_job.sh is still
        # waiting for it (up to 60 s). If it is still there after SUP_STOP_ENFORCE_S, the stop
        # raced a restart this supervisor made: stop that copy too, then leave.
        if [ -n "$req" ] && [ $(( $(now) - req )) -ge "$enforce" ]; then
            say "STOP stream=$stream: a stop was asked for $(( $(now) - req )) s ago but the job is still running (the stop raced a restart); stopping it with stop_job.sh and not restarting"
            STOP_BY=supervise.sh "$BASH" ./scripts/stop_job.sh "$stream" 2>&1 | quote
            exit 0
        fi
        continue
    fi
    sleep 3; job_running && continue    # confirm with a second look 3 s later (no flapping)
    decide
    say "$action stream=$stream: $reason"
    case "$action" in
        STOP|STAND_DOWN) exit 0 ;;
        GIVE_UP)
            say "DETAIL stream=$stream: last line of logs/${stream}.log: $(tail -1 "logs/${stream}.log" 2>/dev/null | cut -c1-300)"
            exit 0 ;;
        WAIT|ERROR) continue ;;
        RESTART|CONTAINER_UP)
            pause "$wait_s"
            if job_running; then
                say "ADOPT stream=$stream: running again after the back-off (someone else started it); not starting another"
                continue
            fi
            first="$action"
            decide                              # a stop may have been asked during the back-off
            if [ "$action" != "$first" ]; then say "$action stream=$stream (after the back-off): $reason"; fi
            case "$action" in
                STOP|STAND_DOWN) exit 0 ;;
                RESTART|CONTAINER_UP) ;;
                *) continue ;;
            esac
            restarts="$restarts $(now)"
            if [ "$(container_state)" != running ]; then
                if container_up; then
                    say "CONTAINER_RUNNING stream=$stream: $container is running again"
                else
                    say "CONTAINER_UP_FAILED stream=$stream: $container not running ${container_wait} s after ./scripts/dc.sh up -d spark; counted as a failed restart, the next check decides"
                    continue
                fi
            fi
            start_job restart ;;
    esac
done
