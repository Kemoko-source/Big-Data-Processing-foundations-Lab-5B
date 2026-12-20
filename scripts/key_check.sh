#!/usr/bin/env bash
# key_check.sh <label> [--run-folder F] [--run-seq A-B] [--replay-folder F] [--window-seq A-B]:
# measure the candidate business keys (jobs/diagnosis/key_check.py, check D14) on a run and its
# replay, and save the output, stamped with the container's limits and the UTC time, to
# evidence/diagnosis/<label>.txt. A label whose file exists is refused. Defaults: the run and
# replay measured on 17 Dec,
#   run 1:  landing/ files 63-461 (evidence/feed/normal_run_1.log)
#   replay: landing/replay_test/, copies of files 233-461 (evidence/feed/replay_test.log)
# (landing/ mounted read-only at /opt/kloudkart/landing_host; until 17 Dec the same files were at
# /opt/kloudkart/landing, which is what the older evidence headers show).
# Exit code: 0 ran, 2 usage or label used, otherwise key_check.py's.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh

label="${1:?usage: ./scripts/key_check.sh <label> [--run-folder F] [--run-seq A-B] [--replay-folder F] [--window-seq A-B]}"
shift
case "$label" in *[!A-Za-z0-9_.-]*) echo "label must be [A-Za-z0-9_.-]" >&2; exit 2 ;; esac
run_folder=/opt/kloudkart/landing_host run_seq=63-461
replay_folder=/opt/kloudkart/landing_host/replay_test window_seq=233-461
while [ $# -gt 0 ]; do
    case "$1" in
        --run-folder) run_folder="$2"; shift 2 ;;
        --run-seq) run_seq="$2"; shift 2 ;;
        --replay-folder) replay_folder="$2"; shift 2 ;;
        --window-seq) window_seq="$2"; shift 2 ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
    esac
done
mkdir -p evidence/diagnosis
out="evidence/diagnosis/$label.txt"
if [ -e "$out" ] || [ -e "${out%.txt}.stderr.log" ]; then
    echo "$out already exists: it is evidence, not overwritten. Use a new label." >&2; exit 2
fi
args=(--run-folder "$run_folder" --run-seq "$run_seq"
      --replay-folder "$replay_folder" --window-seq "$window_seq")

{
    echo "# key check $label: started $(date -u +%Y-%m-%dT%H:%M:%SZ), ${args[*]}"
    echo "# $(limits_line)"
    echo "# other containers: $(other_containers)"
    start=$(date +%s)
    ./scripts/submit.sh diagnosis/key_check.py "${args[@]}" 2>"evidence/diagnosis/$label.stderr.log"
    echo "# key check $label: ended $(date -u +%Y-%m-%dT%H:%M:%SZ), $(( $(date +%s) - start )) s"
} | tee "$out"
