#!/usr/bin/env bash
# cross_run.sh <label> [folder in the container] --runs label:min-max[,label:min-max...]:
# run the read-only check across generator runs (jobs/diagnosis/cross_run.py, check D13)
# and save the output, stamped with the container's limits, the UTC time, the file count
# and what else was running, to evidence/diagnosis/<label>.txt. Stop the generator first.
#   ./scripts/cross_run.sh cross_run_dev_vs_run1 /opt/kloudkart/landing_host --runs dev:2-61,run1:63-461
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

label="${1:?usage: ./scripts/cross_run.sh <label> [folder] --runs label:min-max,...}"
folder="${2:-/opt/kloudkart/landing_host}"   # the repo's landing/, read-only (LANDING_DIR is now a volume)
shift $(( $# >= 2 ? 2 : 1 ))
mkdir -p evidence/diagnosis
out="evidence/diagnosis/$label.txt"

{
    echo "# cross-run check $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), folder $folder $*"
    ./scripts/dc.sh exec -T spark sh -c "echo \"# limits: memory.max=\$(cat /sys/fs/cgroup/memory.max) cpu.max=\$(cat /sys/fs/cgroup/cpu.max), driver \$SPARK_DRIVER_MEMORY, master local[2]\"; echo \"# files in the folder (all runs): \$(ls $folder | grep -c '^events_.*\.csv\$')\""
    echo "# other containers: $(docker ps --format '{{.Names}}' | grep -v -E '^(kk05b-spark-1|kloudkart_analytics)$' | tr '\n' ' ' || true)"
    start=$(date +%s)
    ./scripts/submit.sh diagnosis/cross_run.py "$folder" "$@" 2>"evidence/diagnosis/$label.stderr.log"
    echo "# cross-run check $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ), $(( $(date +%s) - start )) s"
} | tee "$out"
