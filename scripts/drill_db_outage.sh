#!/usr/bin/env bash
# drill_db_outage.sh [outage_s]: drill of a PostgreSQL outage during a supervised live run
# (ADR-001 and ADR-006 listed it as not tested). Not part of the pipeline.
#   ./scripts/drill_db_outage.sh          (outage 120 s)
# On a scratch schema dbdown_<UTC stamp>, stream <schema>_v1, folder
# /opt/kloudkart/landing/<schema> (a new folder in the landing volume; nothing else in landing/
# is touched):
#   1. starts the job under the supervisor (start_supervised.sh), the freshness alert
#      (start_alert.sh, the chosen settings: check every 30 s, fire after 2) and the provided
#      generator at 26 ev/s (today's volume) for 8 minutes
#   2. after 90 s stops the database container (./scripts/dc.sh stop db: the container stops,
#      its data volume stays), waits <outage_s>, starts it again and waits until it is healthy
#   3. if the supervisor gave up meanwhile, does what runbook section 11 tells the on-call
#      engineer: start_supervised.sh again (same stream name, so it resumes from its checkpoint)
#   4. waits for the generator to end and every file to be stored, and for the alert to clear,
#      then stops the alert and the supervisor and reconciles
# Evidence: evidence/drill_db_outage/<stamp>/ (timeline.txt, supervisor.log, job.log, alert.log,
# generator.log, latency.txt, reconcile.txt). Exit code 0 only if the run reconciled.
# No -e: a failing step must be logged in the timeline and the drill must still clean up.
# Whatever way it ends (Ctrl-C, an error, the end), a trap starts the database again if it is
# stopped, and stops the generator, the alert and the supervised job it started.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
outage="${1:-120}"
case "$outage" in ''|*[!0-9]*) echo "usage: ./scripts/drill_db_outage.sh [outage_s]" >&2; exit 2 ;; esac
spark_running || { echo "the Spark container is not running; start it first" >&2; exit 4; }
[ "$(docker inspect -f '{{.State.Health.Status}}' "$KK_DB_CONTAINER" 2>/dev/null)" = healthy ] ||
    { echo "the database container $KK_DB_CONTAINER is not healthy; start it first" >&2; exit 4; }

stamp="$(utc_stamp)"
schema="dbdown_${stamp,,}" ; stream="${schema}_v1"; folder="/opt/kloudkart/landing/${schema}"
out="evidence/drill_db_outage/${stamp}"
mkdir -p "$out" logs
timeline="$out/timeline.txt"
mark() { echo "$(utc_now) $*" | tee -a "$timeline"; }
db_health() { docker inspect -f '{{.State.Status}}/{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$KK_DB_CONTAINER" 2>/dev/null; }
sup_log="logs/supervisor_${stream}.log"
gen_pid="" finished=no
cleanup() {
    [ "$finished" = yes ] && return
    mark "drill ended early: cleanup (database started, generator, alert and job stopped)"
    [ "$(db_health)" = running/healthy ] || ./scripts/dc.sh start db 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
    [ -n "$gen_pid" ] && kill "$gen_pid" 2>/dev/null
    local generator
    for generator in $(docker ps -q --filter "name=${KK_PROJECT}-spark-run"); do
        docker stop "$generator" > /dev/null 2>&1
    done
    ./scripts/stop_alert.sh "$stream" 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
    ./scripts/stop_supervised.sh "$stream" 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

{
    echo "# database outage drill: schema $schema, stream $stream, folder $folder, outage ${outage} s"
    echo "# $(limits_line)"
    echo "# other containers: $(other_containers)"
} > "$timeline"

mark "1. start the job under the supervisor"
./scripts/start_supervised.sh "$schema" "$stream" "$folder" 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
mark "1. start the freshness alert (check every 30 s, fire after 2, clear after 2)"
./scripts/start_alert.sh "$schema" "$stream" "$folder" 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
mark "1. start the generator: 26 ev/s for 8 minutes"
./scripts/generate.sh --cohort "$(env_value COHORT)" --out "$folder" --rate 26 --minutes 8 \
    > "$out/generator.log" 2>&1 &
gen_pid=$!

sleep 90
mark "2. database before the stop: $(db_health); job: $(./scripts/job_status.sh "$schema" "$stream" "$folder" 2>&1 | grep -o 'process=[A-Za-z_]*' | head -1)"
mark "2. STOP the database container: ./scripts/dc.sh stop db"
./scripts/dc.sh stop db 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
mark "2. database: $(db_health)"
sleep "$outage"
mark "2. START the database container after ${outage} s: ./scripts/dc.sh start db"
./scripts/dc.sh start db 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
for _ in $(seq 1 60); do [ "$(db_health)" = running/healthy ] && break; sleep 2; done
mark "2. database: $(db_health)"

sleep 30    # let the supervisor's next check act on a database that answers again
if grep -q ' GIVE_UP ' "$sup_log" 2>/dev/null; then
    mark "3. the supervisor gave up during the outage; on-call action (runbook section 11): start_supervised.sh again"
    ./scripts/start_supervised.sh "$schema" "$stream" "$folder" 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
else
    mark "3. the supervisor did not give up; no on-call action needed"
fi

wait "$gen_pid"; mark "4. generator ended (exit $?)"
caught=no
for _ in $(seq 1 150); do
    line="$(./scripts/dc.sh exec -T -e PYTHONPATH=/opt/kloudkart/jobs spark python3 \
        /opt/kloudkart/jobs/ops/status.py --schema "$schema" --stream "$stream" --folder "$folder" 2>&1)"
    case "$line" in *" pending=0 "*) caught=yes; break ;; esac
    sleep 2
done
mark "4. every file stored: $caught; $line"
for _ in $(seq 1 20); do grep -q 'SENT CLEARED' "logs/alert_${stream}.log" 2>/dev/null && break; sleep 10; done
mark "4. alert emails sent: $(grep -oE 'SENT (FIRING|REMINDER|CLEARED)' "logs/alert_${stream}.log" 2>/dev/null | sort | uniq -c | tr -s ' ' | tr '\n' ';')"
./scripts/stop_alert.sh "$stream" 2>&1 | sed 's/^/    | /' | tee -a "$timeline"
./scripts/stop_supervised.sh "$stream" 2>&1 | sed 's/^/    | /' | tee -a "$timeline"

cp "$sup_log" "$out/supervisor.log"
grep -E '^# |ERROR|Exception' "logs/${stream}.log" | cut -c1-400 > "$out/job.log"
cp "logs/alert_${stream}.log" "$out/alert.log" 2>/dev/null
./scripts/psql.sh -Atc "SELECT 'files ' || count(*) || ', landed-to-stored seconds: median '
    || round(percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM committed_at - landed_at))::numeric, 2)
    || ', max ' || round(max(extract(epoch FROM committed_at - landed_at))::numeric, 2)
    || ', files over 30 s ' || count(*) FILTER (WHERE committed_at - landed_at > interval '30 seconds')
    FROM \"$schema\".batch_files WHERE stream_name = '$stream'" > "$out/latency.txt"
./scripts/reconcile.sh "$schema" "$stream=$folder" > "$out/reconcile.txt" 2>&1
rc=$?
mark "4. reconcile exit $rc ($(grep -E '^# (RECONCILED|[0-9]+ FAILED)' "$out/reconcile.txt"))"
mark "latency (job's own clock, from batch_files): $(cat "$out/latency.txt")"
finished=yes
exit "$rc"
