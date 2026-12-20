#!/usr/bin/env bash
# drill_container_kill.sh <schema> <stream> [timeout_s]: the instructor's side of a drill 1
# rehearsal of a CONTAINER kill during a write (postmortem action 4). Not part of the pipeline.
# jobs/ops/drill_kill.py kills the job's processes from inside the Spark container; it cannot
# kill the container itself. This script runs on the host: it polls pg_stat_activity (inside
# the database container, every 50 ms) for a session from the Spark container's IP that is in a
# transaction which has written something (backend_xid set: the batch's COPY / INSERT has
# started), then runs `docker kill` on the Spark container. It prints, in UTC, the transaction
# it saw, the kill time, and afterwards the ledger's last batch and the job sessions left.
#   ./scripts/drill_container_kill.sh rehearsal rehearsal_v1
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
if [ $# -lt 2 ]; then
    echo "usage: ./scripts/drill_container_kill.sh <schema> <stream> [timeout_s]" >&2
    exit 2
fi
schema="$1" stream="$2" timeout="${3:-300}"
container="${KK05B_PROJECT:-kk05b}-spark-1"
case "$schema" in *[!a-z0-9_]*) echo "schema must be [a-z0-9_]" >&2; exit 2;; esac
case "$stream" in *[!A-Za-z0-9_]*) echo "stream must be [A-Za-z0-9_]" >&2; exit 2;; esac
ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$container")
[ -n "$ip" ] || { echo "$container has no IP (not running?)" >&2; exit 4; }
now() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }
echo "# $(now) watching for a write transaction from $ip (the job in $container); timeout ${timeout} s"

# One shell inside the database container loops psql until it sees the write; its only output
# is the matching row, so the host can kill as soon as the exec returns.
q="SELECT pid, to_char(xact_start AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), state, left(regexp_replace(query, '\s+', ' ', 'g'), 80) FROM pg_stat_activity WHERE client_addr = '$ip' AND backend_xid IS NOT NULL LIMIT 1"
seen=$(./scripts/dc.sh exec -T db sh -c '
    end=$(( $(date +%s) + '"$timeout"' ))
    while [ "$(date +%s)" -lt "$end" ]; do
        r=$(psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -AtF " | " -c "$1")
        [ -n "$r" ] && { echo "$r"; exit 0; }
        sleep 0.05
    done
    exit 1' sh "$q") || { echo "# $(now) no write transaction seen in ${timeout} s; nothing killed" >&2; exit 1; }
docker kill "$container" > /dev/null
echo "# $(now) KILLED container $container (docker kill) while backend [pid | xact_start | state | query] was writing: $seen"

sleep 2
echo "# $(now) batch_ledger after the kill: last batch $(./scripts/psql.sh -Atc "SELECT max(batch_id) || ' at ' || to_char(max(committed_at) AT TIME ZONE 'UTC', 'HH24:MI:SS.US') || 'Z' FROM $schema.batch_ledger WHERE stream_name = '$stream'" 2>&1)"
echo "# $(now) job sessions left in PostgreSQL from $ip: $(./scripts/psql.sh -Atc "SELECT count(*) FROM pg_stat_activity WHERE client_addr = '$ip'")"
echo "# $(now) container state: $(docker inspect -f '{{.State.Status}} (exit {{.State.ExitCode}})' "$container")"
