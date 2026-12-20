#!/usr/bin/env bash
# scoreboard_switch.sh <cutover|rebuild|verify> [args]: drill 2 tooling (runbook.md section 8).
# Runs jobs/ops/scoreboard_switch.py in the Spark container; see its docstring for the
# subcommands. Output is also saved, with UTC start and end times, to
# evidence/drill2/<subcommand>_<schema>_<UTC time>.txt. Exit code: 0 ok, 1 difference, 2 error.
#   ./scripts/scoreboard_switch.sh cutover --schema shopper --stream live_v1
#   ./scripts/scoreboard_switch.sh rebuild --schema shopper --table <new table> \
#       --recount-sql sql/recount/<new table>.sql
#   ./scripts/scoreboard_switch.sh verify --schema shopper --table scoreboard \
#       --recount-sql sql/recount/scoreboard_minute.sql
#
# --recount-sql takes a HOST path (sql/recount/...): sql/ is not mounted in the container (only
# jobs/ is, at /opt/kloudkart/jobs), so this script feeds the file to the job on stdin and
# passes "--recount-sql -". The recount SQL stays with the other committed SQL in sql/, and
# nothing is copied into the container. --out of cutover is a container path; the saved
# evidence file above already holds the same JSON.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
repo="$(pwd)"
if [ $# -lt 1 ]; then
    echo "usage: ./scripts/scoreboard_switch.sh <cutover|rebuild|verify> --schema S [args]" >&2
    exit 2
fi

args=() input=/dev/null schema=unknown
while [ $# -gt 0 ]; do
    case "$1" in
        --recount-sql)
            if [ $# -lt 2 ] || [ ! -f "$2" ]; then
                echo "--recount-sql: host file '${2:-}' not found" >&2; exit 2
            fi
            input="$2"; args+=(--recount-sql -); shift 2
            case "$input" in "$repo"/*) input="${input#"$repo"/}" ;; esac ;;   # print it relative to the repo
        --schema)
            schema="${2:-unknown}"; args+=("$1" "${2:-}"); shift $(( $# < 2 ? 1 : 2 )) ;;
        *)
            args+=("$1"); shift ;;
    esac
done

mkdir -p evidence/drill2
out="evidence/drill2/${args[0]}_${schema}_$(utc_stamp).txt"
{
    echo "# scoreboard_switch.sh ${args[*]}  (recount from: $input)"
    rc=0
    ./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/ops/scoreboard_switch.py \
        "${args[@]}" < "$input" || rc=$?
    echo "# saved to $out"
    exit $rc
} 2>&1 | tee "$out"
