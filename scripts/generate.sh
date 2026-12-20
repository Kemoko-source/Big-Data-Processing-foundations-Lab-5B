#!/usr/bin/env bash
# generate.sh [event_generator.py args...]: run the provided generator (unmodified, mounted
# read-only) in its own one-off container of the Spark image, so it writes into the landing
# volume (LANDING_DIR=spark_landing) without taking CPU from the job's container. The one-off
# container gets the same mounts and the same 2 CPU / 4 GB limits as the spark service, but
# its own cgroup; it is removed when the generator ends. Folders are container paths.
#   ./scripts/generate.sh --cohort cohort_1 --out /opt/kloudkart/landing/live2
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
exec ./scripts/dc.sh run --rm --no-deps -T spark python3 -u /opt/kloudkart/event_generator.py "$@"
