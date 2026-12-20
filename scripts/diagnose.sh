#!/usr/bin/env bash
# diagnose.sh <label> [folder in the container] [--min-seq N] [--max-seq N]: run the read-only
# feed checks (jobs/diagnosis/diagnose.py) and save the output, stamped with the container's
# limits, the UTC time, the file count and what else was running, to
# evidence/diagnosis/<label>.txt. A label whose file exists is refused (evidence is never
# overwritten). Default folder: the repo's landing/ as mounted read-only at
# /opt/kloudkart/landing_host (the dev run and normal run 1; until 17 Dec the same files were at
# /opt/kloudkart/landing, which is what the older evidence headers show). The folder is optional:
# a second argument starting with -- is an option, not a folder.
#   ./scripts/diagnose.sh dev_run_seq002-061_r2 --min-seq 2 --max-seq 61
# Exit code: 0 ran, 2 usage or label used, otherwise diagnose.py's.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh

label="${1:?usage: ./scripts/diagnose.sh <label> [folder in the container] [--min-seq N] [--max-seq N]}"
shift
case "$label" in *[!A-Za-z0-9_.-]*) echo "label must be [A-Za-z0-9_.-]" >&2; exit 2 ;; esac
folder=/opt/kloudkart/landing_host   # the repo's landing/, read-only (LANDING_DIR is now a volume)
case "${1:-}" in --*|'') ;; *) folder="$1"; shift ;; esac   # the rest goes to diagnose.py
mkdir -p evidence/diagnosis
out="evidence/diagnosis/$label.txt"
if [ -e "$out" ] || [ -e "${out%.txt}.stderr.log" ]; then
    echo "$out already exists: it is evidence, not overwritten. Use a new label." >&2; exit 2
fi

{
    echo "# diagnosis $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), folder $folder $*"
    echo "# $(limits_line)"
    ./scripts/dc.sh exec -T spark sh -c 'echo "# files in the folder (all runs): $(ls "$1" | grep -c "^events_.*\.csv\$"), partial files: $(ls -a "$1" | grep -c "\.partial\$")"' sh "$folder"
    echo "# other containers: $(other_containers)"
    start=$(date +%s)
    ./scripts/submit.sh diagnosis/diagnose.py "$folder" "$@" 2>"evidence/diagnosis/$label.stderr.log"
    echo "# diagnosis $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ), $(( $(date +%s) - start )) s"
} | tee "$out"
