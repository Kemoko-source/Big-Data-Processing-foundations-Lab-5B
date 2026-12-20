#!/usr/bin/env bash
# diagnose.sh <label> [folder in the container] [--min-seq N] [--max-seq N]: run the read-only feed checks
# (jobs/diagnosis/diagnose.py) and save the output, stamped with the container's limits,
# the UTC time, the file count and what else was running, to evidence/diagnosis/<label>.txt.
# Default folder: the repo's landing/ as mounted read-only at /opt/kloudkart/landing_host (the dev run and normal run 1).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

label="${1:?usage: ./scripts/diagnose.sh <label> [folder in the container]}"
folder="${2:-/opt/kloudkart/landing_host}"   # the repo's landing/, read-only (LANDING_DIR is now a volume)
shift $(( $# >= 2 ? 2 : 1 ))   # anything after the folder goes to diagnose.py (--min-seq/--max-seq)
mkdir -p evidence/diagnosis
out="evidence/diagnosis/$label.txt"

{
    echo "# diagnosis $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), folder $folder $*"
    ./scripts/dc.sh exec -T spark sh -c "echo \"# limits: memory.max=\$(cat /sys/fs/cgroup/memory.max) cpu.max=\$(cat /sys/fs/cgroup/cpu.max), driver \$SPARK_DRIVER_MEMORY, master local[2]\"; echo \"# files in the folder (all runs): \$(ls $folder | grep -c '^events_.*\.csv\$'), partial files: \$(ls -a $folder | grep -c '\.partial\$')\""
    echo "# other containers: $(docker ps --format '{{.Names}}' | grep -v -E '^(kk05b-spark-1|kloudkart_analytics)$' | tr '\n' ' ' || true)"
    start=$(date +%s)
    ./scripts/submit.sh diagnosis/diagnose.py "$folder" "$@" 2>"evidence/diagnosis/$label.stderr.log"
    echo "# diagnosis $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ), $(( $(date +%s) - start )) s"
} | tee "$out"
