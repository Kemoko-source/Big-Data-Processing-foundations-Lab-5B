#!/usr/bin/env bash
# submit.sh <job under jobs/> [args...]: spark-submit one of our jobs inside the spark
# container, with jobs/ on PYTHONPATH so the shared kloudkart package imports. The job
# reads PG* from the container environment the compose file sets.
#   ./scripts/submit.sh stream_events.py
set -euo pipefail
export MSYS_NO_PATHCONV=1

if [ $# -lt 1 ]; then
    echo "usage: ./scripts/submit.sh <job file under jobs/> [args...]" >&2
    exit 2
fi
job="$1"; shift
exec "$(dirname "$0")/dc.sh" exec -T -e PYTHONPATH=/opt/kloudkart/jobs spark \
    spark-submit "/opt/kloudkart/jobs/$job" "$@"
