#!/usr/bin/env bash
# cross_run.sh <label> [folder in the container] --runs label:min-max[,label:min-max...]:
# run the read-only check across generator runs (jobs/diagnosis/cross_run.py, check D13)
# and save the output, stamped with the container's limits, the UTC time, the file count
# and what else was running, to evidence/diagnosis/<label>.txt. Stop the generator first.
# A label whose file exists is refused (evidence is never overwritten). The folder is
# optional: a second argument starting with -- is an option, not a folder. Default: the repo's
# landing/ mounted read-only at /opt/kloudkart/landing_host (until 17 Dec the same files were
# at /opt/kloudkart/landing, which is what the older evidence headers show).
#   ./scripts/cross_run.sh cross_run_dev_vs_run1_r2 --runs dev:2-61,run1:63-461
# Exit code: 0 ran, 2 usage or label used, otherwise cross_run.py's.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh

label="${1:?usage: ./scripts/cross_run.sh <label> [folder] --runs label:min-max,...}"
shift
case "$label" in *[!A-Za-z0-9_.-]*) echo "label must be [A-Za-z0-9_.-]" >&2; exit 2 ;; esac
folder=/opt/kloudkart/landing_host   # the repo's landing/, read-only (LANDING_DIR is now a volume)
case "${1:-}" in --*|'') ;; *) folder="$1"; shift ;; esac   # the rest goes to cross_run.py
mkdir -p evidence/diagnosis
out="evidence/diagnosis/$label.txt"
if [ -e "$out" ] || [ -e "${out%.txt}.stderr.log" ]; then
    echo "$out already exists: it is evidence, not overwritten. Use a new label." >&2; exit 2
fi

{
    echo "# cross-run check $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), folder $folder $*"
    echo "# $(limits_line)"
    ./scripts/dc.sh exec -T spark sh -c 'echo "# files in the folder (all runs): $(ls "$1" | grep -c "^events_.*\.csv\$")"' sh "$folder"
    echo "# other containers: $(other_containers)"
    start=$(date +%s)
    ./scripts/submit.sh diagnosis/cross_run.py "$folder" "$@" 2>"evidence/diagnosis/$label.stderr.log"
    echo "# cross-run check $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ), $(( $(date +%s) - start )) s"
} | tee "$out"
