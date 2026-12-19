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
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
fresh="${1:-5}" outage="${2:-33}" after="${3:-6}"
start=$(date -u +%Y%m%dT%H%M%SZ)
schema=alert_demo stream=alert_demo_v1 folder=/opt/kloudkart/landing/alert_demo
ev="evidence/alert/$start"; mkdir -p "$ev" logs
meta="$ev/meta.txt"
ts() { date -u +%Y-%m-%dT%H:%M:%SZ; }
note() { echo "$(ts) $*" | tee -a "$meta"; }
mailpit="http://localhost:${MAILPIT_UI_PORT:-8025}"

note "alert demo: fresh=${fresh}min outage=${outage}min after=${after}min schema=$schema stream=$stream folder=$folder"
./scripts/dc.sh exec -T spark sh -c 'echo "limits: cpu.max=$(cat /sys/fs/cgroup/cpu.max) memory.max=$(cat /sys/fs/cgroup/memory.max)"' >> "$meta"
echo "alert settings: threshold 30 s, check every 30 s, fire after 2 late checks, clear after 2 on-time checks, remind every 30 min; alert in its own container (Spark image, same 2 CPU / 4 GB limit)" >> "$meta"
docker ps --format '{{.Names}}' | sed 's/^/running container: /' >> "$meta"

./scripts/apply_sql.sh "$schema" > /dev/null
./scripts/dc.sh exec -T spark mkdir -p "$folder"
curl -s -X DELETE "$mailpit/api/v1/messages" > /dev/null && note "Mailpit inbox emptied"

./scripts/start_job.sh "$schema" "$stream" "$folder" || exit 1
note "job started"
./scripts/start_alert.sh "$schema" "$stream" "$folder" > /dev/null || exit 1
note "alert started"
( ./scripts/generate.sh --cohort cohort_1 --out "$folder" --minutes $((fresh + outage + after + 2)) \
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
wait_for "SENT FIRING" 600 && note "FIRING seen in the alert log"
./scripts/job_status.sh "$schema" "$stream" "$folder" > "$ev/status_at_firing.txt" 2>&1
left=$((outage * 60 - ($(date +%s) - outage_at))); [ $left -gt 0 ] && sleep $left

note "RECOVERY: starting the job again"
./scripts/start_job.sh "$schema" "$stream" "$folder" >> "$meta" 2>&1
note "job started again"
wait_for "SENT CLEARED" 900 && note "CLEARED seen in the alert log"
./scripts/job_status.sh "$schema" "$stream" "$folder" > "$ev/status_at_cleared.txt" 2>&1

sleep $((after * 60))
note "stopping alert and job"
./scripts/stop_alert.sh "$stream" >> "$meta" 2>&1
while [ -n "$(docker ps -q --filter 'name=kk05b-spark-run')" ]; do sleep 5; done   # generator container
note "generator finished"
sleep 15
./scripts/stop_job.sh "$stream" >> "$meta" 2>&1
note "job stopped"

cp "logs/alert_${stream}.log" "$ev/alert.log"
cp "logs/${stream}.log" "$ev/job.log"
curl -s "$mailpit/api/v1/messages" > "$ev/mailpit_messages.json"
python - "$ev" "$mailpit" <<'PY'
import json, sys, urllib.request
ev, base = sys.argv[1], sys.argv[2]
msgs = json.load(open(f"{ev}/mailpit_messages.json"))["messages"]
with open(f"{ev}/emails.txt", "w", encoding="utf-8", newline="\n") as out:
    for m in sorted(msgs, key=lambda m: m["Created"]):
        full = json.load(urllib.request.urlopen(f"{base}/api/v1/message/{m['ID']}"))
        out.write(f"=== received by Mailpit {m['Created']}\nFrom: {full['From']['Address']}\n"
                  f"To: {', '.join(t['Address'] for t in full['To'])}\nSubject: {full['Subject']}\n\n"
                  f"{full['Text'].rstrip()}\n\n")
print(f"{len(msgs)} email(s) saved to {ev}/emails.txt")
PY
./scripts/reconcile.sh "$schema" "$stream=$folder" > "$ev/reconcile.txt" 2>&1; echo "reconcile_exit=$?" >> "$meta"
note "done"
grep -E "SENT|SEND FAILED" "$ev/alert.log"
