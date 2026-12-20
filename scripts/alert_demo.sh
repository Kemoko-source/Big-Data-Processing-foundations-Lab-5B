#!/usr/bin/env bash
# alert_demo.sh [fresh_minutes] [outage_minutes] [after_minutes]: show the freshness alert firing,
# reminding and clearing on a real run (brief deliverable 5). Defaults 5 / 33 / 6.
#   1. a new job on its own schema and folder, the alert on it, Mailpit inbox emptied
#   2. the generator at today's normal pace (no --rate) for the whole demo
#   3. fresh_minutes of normal running (no alert expected)
#   4. the job is stopped for outage_minutes (files keep landing; the alert should fire after
#      2 late checks, and remind after 30 min if outage_minutes > 30)
#   5. the job is restarted (section 2 of the runbook); the alert should clear after it catches up
#   6. after_minutes more, then everything stops; reconcile; evidence saved
# Evidence: evidence/alert/<UTC start>/ (alert log, every email as sent, status snapshots,
# reconcile, meta with limits and UTC times).
# Each demo has its own schema, stream and folder, named from its UTC start
# (alert_<yyyymmddthhmmssz>), so a second demo never resumes or mixes in an earlier one's data.
# (The demo of 19 Dec, before this change, used schema alert_demo, stream alert_demo_v1.)
# The generator's cohort is COHORT from .env.
# No -e: once the job is running, every later step (stop, reconcile, saving the emails) must
# run even if a wait times out; each outcome is written to meta.txt instead.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
fresh="${1:-5}" outage="${2:-33}" after="${3:-6}"
for value in "$fresh" "$outage" "$after"; do
    case "$value" in ''|*[!0-9]*)
        echo "usage: ./scripts/alert_demo.sh [fresh_minutes] [outage_minutes] [after_minutes] (whole numbers)" >&2
        exit 2 ;;
    esac
done
# Waits, overridable from the environment:
FIRING_WAIT_S="${FIRING_WAIT_S:-600}"     # FIRING within this after the stop (2 checks of 30 s + slack)
CLEARED_WAIT_S="${CLEARED_WAIT_S:-900}"   # CLEARED within this after the restart (catch-up + 2 checks)
start=$(utc_stamp)
schema="alert_${start,,}"
stream="${schema}_v1" folder="/opt/kloudkart/landing/${schema}"
ev="evidence/alert/$start"; mkdir -p "$ev" logs
py="$(find_python)" || { echo "no Python ${KK_MIN_PY}+ on the host (tried python3, python, py)" >&2; exit 5; }
cohort="$(env_value COHORT)"
[ -n "$cohort" ] || { echo "COHORT is not set in .env (./scripts/setup_env.sh <cohort>)" >&2; exit 2; }
meta="$ev/meta.txt"
note() { echo "$(utc_now) $*" | tee -a "$meta"; }
mailpit_port="$(env_value MAILPIT_UI_PORT)"
mailpit="http://localhost:${mailpit_port:-8025}"

note "alert demo: fresh=${fresh}min outage=${outage}min after=${after}min schema=$schema stream=$stream folder=$folder"
limits_line >> "$meta"
echo "alert settings: threshold 30 s, check every 30 s, fire after 2 late checks, clear after 2 on-time checks, remind every 30 min; alert in its own container (Spark image, same 2 CPU / 4 GB limit)" >> "$meta"
docker ps --format '{{.Names}}' | sed 's/^/running container: /' >> "$meta"

./scripts/apply_sql.sh "$schema" > /dev/null
./scripts/dc.sh exec -T spark mkdir -p "$folder"
curl -s -X DELETE "$mailpit/api/v1/messages" > /dev/null && note "Mailpit inbox emptied"

# If the demo is interrupted or fails from here on, stop what it started (nothing is deleted).
finished=no
cleanup() {
    [ "$finished" = yes ] && return
    note "demo ended early: stopping the alert, the job and the generator (cleanup)"
    ./scripts/stop_alert.sh "$stream" >> "$meta" 2>&1
    ./scripts/stop_job.sh "$stream" >> "$meta" 2>&1
    local generator
    for generator in $(docker ps -q --filter "name=${KK_PROJECT}-spark-run"); do
        docker stop "$generator" >> "$meta" 2>&1
    done
}
trap cleanup EXIT
trap 'exit 130' INT TERM
./scripts/start_job.sh "$schema" "$stream" "$folder" || exit 1
note "job started"
./scripts/start_alert.sh "$schema" "$stream" "$folder" > /dev/null || exit 1
note "alert started"
( ./scripts/generate.sh --cohort "$cohort" --out "$folder" --minutes $((fresh + outage + after + 2)) \
    > "$ev/generator.log" 2>&1 & )
note "generator started (normal pace)"

sleep $((fresh * 60))
./scripts/job_status.sh "$schema" "$stream" "$folder" > "$ev/status_before_outage.txt" 2>&1
outage_at=$(date +%s)
note "OUTAGE: stopping the job"
./scripts/stop_job.sh "$stream" >> "$meta" 2>&1
note "job stopped"

# When FIRING is sent, record what the responder's first action would show.
wait_for() {   # wait_for <log text> <max seconds>
    local t=0
    until grep -q "$1" "logs/alert_${stream}.log"; do
        sleep 5; t=$((t + 5))
        [ $t -ge "$2" ] && { note "NOT SEEN within $2 s: $1"; return 1; }
    done
    return 0   # (the loop's own status is its last body command's, which can be non-zero)
}
wait_for "SENT FIRING" "$FIRING_WAIT_S" && note "FIRING seen in the alert log"
./scripts/job_status.sh "$schema" "$stream" "$folder" > "$ev/status_at_firing.txt" 2>&1
left=$((outage * 60 - ($(date +%s) - outage_at))); [ $left -gt 0 ] && sleep $left

note "RECOVERY: starting the job again"
./scripts/start_job.sh "$schema" "$stream" "$folder" >> "$meta" 2>&1
note "job started again"
wait_for "SENT CLEARED" "$CLEARED_WAIT_S" && note "CLEARED seen in the alert log"
./scripts/job_status.sh "$schema" "$stream" "$folder" > "$ev/status_at_cleared.txt" 2>&1

sleep $((after * 60))
note "stopping alert and job"
./scripts/stop_alert.sh "$stream" >> "$meta" 2>&1
while [ -n "$(docker ps -q --filter "name=${KK_PROJECT}-spark-run")" ]; do sleep 5; done   # generator container
note "generator finished"
sleep 15
./scripts/stop_job.sh "$stream" >> "$meta" 2>&1
note "job stopped"

cp "logs/alert_${stream}.log" "$ev/alert.log"
cp "logs/${stream}.log" "$ev/job.log"
curl -s "$mailpit/api/v1/messages" > "$ev/mailpit_messages.json"
# Every email Mailpit received, oldest first, as plain text (From, To, Subject, body).
"$py" - "$ev" "$mailpit" <<'PY'
import json
import sys
import urllib.request

evidence_dir, base = sys.argv[1], sys.argv[2]
with open(f"{evidence_dir}/mailpit_messages.json", encoding="utf-8") as listing:
    messages = json.load(listing)["messages"]


def created(message):
    return message["Created"]


with open(f"{evidence_dir}/emails.txt", "w", encoding="utf-8", newline="\n") as out:
    for message in sorted(messages, key=created):
        with urllib.request.urlopen(f"{base}/api/v1/message/{message['ID']}") as response:
            full = json.load(response)
        recipients = ", ".join(to["Address"] for to in full["To"])
        out.write(f"=== received by Mailpit {message['Created']}\nFrom: {full['From']['Address']}\n"
                  f"To: {recipients}\nSubject: {full['Subject']}\n\n{full['Text'].rstrip()}\n\n")
print(f"{len(messages)} email(s) saved to {evidence_dir}/emails.txt")
PY
./scripts/reconcile.sh "$schema" "$stream=$folder" > "$ev/reconcile.txt" 2>&1; echo "reconcile_exit=$?" >> "$meta"
finished=yes
note "done"
grep -E "SENT|SEND FAILED" "$ev/alert.log"
