#!/usr/bin/env bash
# start_alert.sh <schema> <stream> <folder> [freshness_alert.py args]: start the freshness alert
# for one stream, in the background, in its OWN one-off container from the Spark image (named
# <project>-alert-<stream>, project kk05b by default), so it keeps watching if the job's
# container stops or hangs. Starts Mailpit (compose profile "alerts", the provided bundle's
# service) if it is not up.
# Log: logs/alert_<stream>.log. Inbox: http://localhost:<MAILPIT_UI_PORT, default 8025>.
# Stop with ./scripts/stop_alert.sh <stream>.
#   ./scripts/start_alert.sh shopper live_v1 /opt/kloudkart/landing/live
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
if [ $# -lt 3 ]; then
    echo "usage: ./scripts/start_alert.sh <schema> <stream> <folder> [args]" >&2; exit 2
fi
schema="$1" stream="$2" folder="$3"; shift 3
name="${KK_PROJECT}-alert-${stream//_/-}"

if [ -n "$(docker ps -q --filter "name=^${name}\$")" ]; then
    echo "an alert for stream $stream is already running ($name); not starting another" >&2; exit 1
fi
./scripts/dc.sh --profile alerts up -d mailpit > /dev/null 2>&1
mkdir -p logs
( nohup ./scripts/dc.sh run --rm --no-deps -T --name "$name" -w /opt/kloudkart/jobs spark \
    python3 -u -m ops.freshness_alert \
    --schema "$schema" --stream "$stream" --folder "$folder" "$@" \
    >> "logs/alert_${stream}.log" 2>&1 < /dev/null & )
for _ in 1 2 3 4 5 6 7 8 9 10; do
    sleep 2
    grep -q "freshness alert started" "logs/alert_${stream}.log" 2>/dev/null && break
done
if [ -n "$(docker ps -q --filter "name=^${name}\$")" ]; then
    echo "alert started for $stream in container $name; log logs/alert_${stream}.log"
    tail -2 "logs/alert_${stream}.log"
else
    echo "alert did not start; see logs/alert_${stream}.log" >&2; tail -5 "logs/alert_${stream}.log" >&2; exit 1
fi
