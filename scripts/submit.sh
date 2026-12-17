#!/usr/bin/env bash
# submit.sh <job under jobs/> [args...]: spark-submit one of our jobs inside the spark
# container. The job reads PG* from the container environment the compose file sets.
#   ./scripts/submit.sh stream_events.py
set -euo pipefail
export MSYS_NO_PATHCONV=1

if [ $# -lt 1 ]; then
    echo "usage: ./scripts/submit.sh <job file under jobs/> [args...]" >&2
    exit 2
fi
job="$1"; shift
exec "$(dirname "$0")/dc.sh" exec -T spark spark-submit "/opt/kloudkart/jobs/$job" "$@"
