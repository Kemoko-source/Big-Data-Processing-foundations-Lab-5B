#!/usr/bin/env bash
# key_check.sh <label>: measure the candidate business keys (jobs/diagnosis/key_check.py,
# check D14) on normal run 1 and its replay, and save the output, stamped with the container's
# limits and the UTC time, to evidence/diagnosis/<label>.txt.
#   run 1:  landing/ files 63-461 (evidence/feed/normal_run_1.log)
#   replay: landing/replay_test/, copies of files 233-461 (evidence/feed/replay_test.log)
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

label="${1:?usage: ./scripts/key_check.sh <label>}"
mkdir -p evidence/diagnosis
out="evidence/diagnosis/$label.txt"
args=(--run-folder /opt/kloudkart/landing_host --run-seq 63-461
      --replay-folder /opt/kloudkart/landing_host/replay_test --window-seq 233-461)

{
    echo "# key check $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), ${args[*]}"
    ./scripts/dc.sh exec -T spark sh -c 'echo "# limits: memory.max=$(cat /sys/fs/cgroup/memory.max) cpu.max=$(cat /sys/fs/cgroup/cpu.max), driver $SPARK_DRIVER_MEMORY, master local[2]"'
    echo "# other containers: $(docker ps --format '{{.Names}}' | grep -v -E '^(kk05b-spark-1|kloudkart_analytics)$' | tr '\n' ' ' || true)"
    start=$(date +%s)
    ./scripts/submit.sh diagnosis/key_check.py "${args[@]}" 2>"evidence/diagnosis/$label.stderr.log"
    echo "# key check $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ), $(( $(date +%s) - start )) s"
} | tee "$out"
