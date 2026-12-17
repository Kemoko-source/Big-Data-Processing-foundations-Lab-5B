#!/usr/bin/env bash
# reconcile.sh <schema> <stream>=<folder> [...] [--grace S]: run jobs/reconcile.py in the Spark
# container (folders are container paths). Output, stamped with limits and UTC time, goes to
# evidence/reconcile/<schema>_<UTC time>.txt. Exit code 0 only if everything reconciled.
#   ./scripts/reconcile.sh shopper live_v1=/opt/kloudkart/landing/live --grace 30
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
if [ $# -lt 2 ]; then
    echo "usage: ./scripts/reconcile.sh <schema> <stream>=<folder> [...] [--grace S]" >&2
    exit 2
fi
mkdir -p evidence/reconcile
stamp=$(date -u +%Y%m%dT%H%M%SZ)
out="evidence/reconcile/${1}_${stamp}.txt"
{
    echo "# reconcile: started $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    ./scripts/dc.sh exec -T spark sh -c 'echo "# limits: memory.max=$(cat /sys/fs/cgroup/memory.max) cpu.max=$(cat /sys/fs/cgroup/cpu.max), master local[2]"'
    ./scripts/submit.sh reconcile.py "$@" 2> "${out%.txt}.stderr.log"
    echo "# reconcile: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | tee "$out"
grep -q '^# RECONCILED' "$out"
