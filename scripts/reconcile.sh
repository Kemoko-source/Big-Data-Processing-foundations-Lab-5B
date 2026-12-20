#!/usr/bin/env bash
# reconcile.sh <schema> <stream>=<folder> [...] [--grace S]: run jobs/reconcile.py in the Spark
# container (folders are container paths). Output, stamped with limits and UTC time, goes to
# evidence/reconcile/<schema>_<UTC time>.txt; an existing file is never overwritten.
# Exit code: 0 reconciled, 1 a check failed, 2 usage (bad schema name, file exists), 4 the Spark
# container is not running.
#   ./scripts/reconcile.sh shopper live_v1=/opt/kloudkart/landing/live --grace 30
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
if [ $# -lt 2 ]; then
    echo "usage: ./scripts/reconcile.sh <schema> <stream>=<folder> [...] [--grace S]" >&2
    exit 2
fi
valid_name schema "$1"
spark_running || { echo "the Spark container is not running; start it: ./scripts/dc.sh up -d spark" >&2; exit 4; }
mkdir -p evidence/reconcile
stamp=$(date -u +%Y%m%dT%H%M%SZ)
out="evidence/reconcile/${1}_${stamp}.txt"
if [ -e "$out" ]; then
    echo "reconcile.sh: $out exists (a reconcile of $1 started this second); run it again" >&2
    exit 2
fi
{
    echo "# reconcile: started $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "# $(limits_line)"
    ./scripts/submit.sh reconcile.py "$@" 2> "${out%.txt}.stderr.log"
    echo "# reconcile: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | tee "$out"
grep -q '^# RECONCILED' "$out"
