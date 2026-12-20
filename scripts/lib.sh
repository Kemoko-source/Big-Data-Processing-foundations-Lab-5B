# lib.sh: helpers shared by the scripts in scripts/. Sourced, never run on its own:
#   . "$(dirname "$0")/lib.sh"            (after the script's own `cd` to the repo root, or not)
# It only defines names; it changes no directory, starts nothing and prints nothing.
# Every value here that names a container follows KK05B_PROJECT (default kk05b), the compose
# project name dc.sh uses, so a fresh-clone check beside the real stack (KK05B_PROJECT=
# kk05bclone) never looks at the real stack's containers.

export MSYS_NO_PATHCONV=1   # Git Bash: keep container paths like /opt/kloudkart as they are

KK_PROJECT="${KK05B_PROJECT:-kk05b}"
KK_SPARK_CONTAINER="${KK_PROJECT}-spark-1"
KK_DB_CONTAINER=kloudkart_analytics          # container_name fixed by the provided compose file
KK_MIN_PY=3.10                               # host Python: supervise.sh, load_step.sh and run_tests.sh use it

# spark_running: true when the Spark service's own container is running.
spark_running() {
    [ "$(docker inspect -f '{{.State.Running}}' "$KK_SPARK_CONTAINER" 2>/dev/null)" = true ]
}

# job_pattern <stream>: the pgrep -f pattern of the streaming job of one stream, as the
# job's command line shows it (start_job, stop_job, job_status and supervise use the same one).
job_pattern() {
    printf '%s' "SparkSubmit.*stream_events\\.py.*--stream-name ${1}( |\$)"
}

# limits_line: one line, the Spark container's limits as its cgroup reports them, the driver
# memory, the master and the container's Python. Callers add their own prefix ("# ").
limits_line() {
    ./scripts/dc.sh exec -T spark sh -c 'echo "limits: memory.max=$(cat /sys/fs/cgroup/memory.max) cpu.max=$(cat /sys/fs/cgroup/cpu.max), driver ${SPARK_DRIVER_MEMORY:-?}, master local[2], $(python3 --version 2>&1)"'
}

# other_containers: the running containers other than this project's Spark and database, on
# one line (what else was running during a measurement).
other_containers() {
    docker ps --format '{{.Names}}' | grep -v -E "^(${KK_SPARK_CONTAINER}|${KK_DB_CONTAINER})\$" | tr '\n' ' ' || true
}

# find_python: prints the first host Python >= KK_MIN_PY among python3, python and py, or
# returns 1. On Windows "python3" can be the Microsoft Store stub, which fails the version
# check and is skipped.
find_python() {
    local c major="${KK_MIN_PY%%.*}" minor="${KK_MIN_PY#*.}"
    for c in python3 python py; do
        if command -v "$c" > /dev/null 2>&1 &&
           "$c" -c "import sys; sys.exit(sys.version_info < ($major, $minor))" > /dev/null 2>&1; then
            echo "$c"; return 0
        fi
    done
    return 1
}

# env_value <KEY>: the value of one NON-secret key of the repo-root .env (CR stripped).
# Refuses the password keys, so a secret is never read into a script variable by mistake.
env_value() {
    case "$1" in *PASSWORD*) echo "env_value: refusing to read $1" >&2; return 2 ;; esac
    sed -n "s/^$1=//p" .env 2>/dev/null | tr -d '\r' | tail -1
}

# valid_name <what> <value>: exit 2 unless value is a plain lower-case SQL name [a-z0-9_],
# because schema names are written into SQL text.
valid_name() {
    if [[ ! "$2" =~ ^[a-z_][a-z0-9_]*$ ]]; then
        echo "$1 '$2' refused: use lower-case letters, digits and _ only" >&2
        exit 2
    fi
}

# utc_now / utc_stamp: 2026-12-20T11:42:05Z and 20261220T114205Z.
utc_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
utc_stamp() { date -u +%Y%m%dT%H%M%SZ; }
