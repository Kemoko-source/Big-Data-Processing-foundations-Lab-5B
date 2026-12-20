#!/usr/bin/env bash
# load_step.sh <label> <rate> [--flash-sale] [--minutes M] [--engine spark|poller] [--interval S]
#              [--defender]:
# one load-test step, end to end. --engine poller runs the plain-Python poller (jobs/poller.py,
# the simpler design) instead of the Spark job, in the same container, polling every S seconds
# (default 5, the Spark trigger); everything else (probe, samplers, reconcile) is the same.
# --defender also samples Microsoft Defender's CPU on the host (scripts/sample_defender.ps1).
#   ./scripts/load_step.sh x3 79
#   ./scripts/load_step.sh x3flash_r4 158 --flash-sale --defender
# Folder /opt/kloudkart/landing/load_<label> (landing volume), schema load_<label>, stream
# load_<label>_v1, its own checkpoint. A label already used (evidence folder, invalid-run folder
# or schema) is refused: re-running it would resume the old checkpoint and overwrite the old
# evidence. Pick a new label (x3flash_r4). Steps, all logged to evidence/load/<label>/:
#   1. start the job and wait until it is up; start the outside probe (1 s polls), a docker
#      stats sampler (every 2 s: every container of this project and the database, CPU % of one
#      core and memory) and a host sampler (every 5 s: Windows total CPU %, the WSL2 VM's load
#      average); with --defender, the Defender sampler (security_cpu.csv)
#   2. run the generator (cohort from .env) at --rate <rate> for M minutes (default 5) in its
#      own container; its exit code is recorded (gen_exit)
#   3. wait for the job to store every file (catch-up), up to CATCHUP_MAX_S, and time it
#   4. stop the probe, the samplers and the job; reconcile; summarise; add the step's row to
#      evidence/load/results.md (jobs/ops/load_result.py, run as the module ops.load_result)
# Whatever way the script ends (Ctrl-C, an error, the end), the samplers and the probe are
# stopped, and the job too if this script started it and it is still running.
# Exit code: 0 the step ran to the end (whether it held is in results.md), 1 the job did not
# start or come up, 2 usage or label already used, 5 no host Python.
# No -e: after the job is up, every later step must run (stop, reconcile, summary) even if one
# fails; each failure is recorded in meta.txt instead.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
if [ $# -lt 2 ]; then
    echo "usage: ./scripts/load_step.sh <label> <rate> [--flash-sale] [--minutes M] [--engine spark|poller] [--interval S] [--defender]" >&2
    exit 2
fi
label="$1" rate="$2"; shift 2
flash="" minutes=5 engine=spark interval=5 defender=no
needs_value() {   # needs_value <option> <arguments left>: the option must be followed by a value
    [ "$2" -ge 2 ] || { echo "$1 needs a value" >&2; exit 2; }
}
while [ $# -gt 0 ]; do
    case "$1" in
        --flash-sale) flash="--flash-sale"; shift ;;
        --minutes) needs_value "$1" $#; minutes="$2"; shift 2 ;;
        --engine) needs_value "$1" $#; engine="$2"; shift 2 ;;
        --interval) needs_value "$1" $#; interval="$2"; shift 2 ;;
        --defender) defender=yes; shift ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
    esac
done
valid_name label "$label"
whole_number() {  # whole_number <name> <value>: a whole number > 0, else usage error
    case "$2" in ''|*[!0-9]*|0) echo "$1 must be a whole number > 0, got '$2'" >&2; exit 2 ;; esac
}
whole_number rate "$rate"
whole_number --minutes "$minutes"
whole_number --interval "$interval"
case "$engine" in spark|poller) ;; *) echo "--engine must be spark or poller" >&2; exit 2 ;; esac
# Limits, overridable from the environment (defaults as used for every recorded step):
CATCHUP_MAX_S="${CATCHUP_MAX_S:-600}"             # longer catch-up = "did not catch up"
PROBE_EXTRA_MINUTES="${PROBE_EXTRA_MINUTES:-15}"  # the probe runs this long after the generator
JOB_UP_MAX_S="${JOB_UP_MAX_S:-60}"                # the job must log "start:" within this
for setting in CATCHUP_MAX_S PROBE_EXTRA_MINUTES JOB_UP_MAX_S; do
    whole_number "$setting" "${!setting}"
done

schema="load_${label}" stream="load_${label}_v1" folder="/opt/kloudkart/landing/load_${label}"
out="evidence/load/${label}"
used=""
[ -e "$out" ] && used="$out exists"
for f in evidence/load/invalid/"${label}"_*; do [ -e "$f" ] && used="$f exists"; done
if [ -n "$(./scripts/psql.sh -Atc "SELECT 1 FROM information_schema.schemata WHERE schema_name = '$schema'")" ]; then
    used="schema $schema exists"
fi
if [ -n "$used" ]; then
    echo "label $label already used ($used): a re-run would resume its checkpoint and overwrite its evidence." \
         "Pick a new label, e.g. ${label}_r2 (or the next free _rN)." >&2
    exit 2
fi
py="$(find_python)" || { echo "no Python ${KK_MIN_PY}+ on the host (tried python3, python, py)" >&2; exit 5; }
cohort="$(env_value COHORT)"
[ -n "$cohort" ] || { echo "COHORT is not set in .env (./scripts/setup_env.sh <cohort>)" >&2; exit 2; }
mkdir -p "$out" logs
meta="$out/meta.txt"
echo "label=$label rate=$rate flash=${flash:+yes} minutes=$minutes schema=$schema stream=$stream folder=$folder engine=$engine interval=$interval defender=$defender cohort=$cohort" > "$meta"
echo "$(limits_line); engine $engine, every $interval s; landing and checkpoints on Docker volumes" >> "$meta"
echo "other_containers=$(other_containers | tr ' ' ',')" >> "$meta"

sampler="" hostsampler="" defsampler="" job_started=no job_stopped=no
stop_engine() {
    if [ "$engine" = poller ]; then
        ./scripts/dc.sh exec -T spark pkill -f "jobs/poller.py .*--stream-name $stream " || true
        sleep 2
    else
        ./scripts/stop_job.sh "$stream"
    fi
    job_stopped=yes
}
cleanup() {
    [ -n "$sampler" ] && kill "$sampler" 2>/dev/null
    [ -n "$hostsampler" ] && kill "$hostsampler" 2>/dev/null
    [ -n "$defsampler" ] && kill "$defsampler" 2>/dev/null
    ./scripts/dc.sh exec -T spark pkill -f "/opt/kloudkart/jobs/ops/probe.py --schema $schema " > /dev/null 2>&1
    if [ "$job_started" = yes ] && [ "$job_stopped" = no ]; then
        echo "cleanup=$(utc_now) the step ended early; stopping the job" >> "$meta"
        stop_engine
    fi
    return 0
}
trap cleanup EXIT
trap 'exit 130' INT TERM

# 1. job, probe, samplers
./scripts/dc.sh exec -T spark mkdir -p "$folder"
if [ "$engine" = poller ]; then
    ./scripts/apply_sql.sh "$schema" > /dev/null
    ( nohup ./scripts/dc.sh exec -T -e PYTHONPATH=/opt/kloudkart/jobs spark python3 -u \
        /opt/kloudkart/jobs/poller.py --folder "$folder" --schema "$schema" --stream-name "$stream" \
        --interval-seconds "$interval" >> "logs/${stream}.log" 2>&1 < /dev/null & )
    job_started=yes
else
    ./scripts/start_job.sh "$schema" "$stream" "$folder" --trigger-seconds "$interval" || exit 1
    job_started=yes
fi
up=no
for _ in $(seq 1 $(( JOB_UP_MAX_S / 2 ))); do
    if grep -q " start: folder=$folder " "logs/${stream}.log" 2>/dev/null; then up=yes; break; fi
    sleep 2
done
if [ "$up" = no ]; then
    echo "job_up=NEVER (no start line in logs/${stream}.log within ${JOB_UP_MAX_S} s)" >> "$meta"
    echo "the job did not come up within ${JOB_UP_MAX_S} s; see logs/${stream}.log" >&2
    exit 1
fi
sleep 5
echo "job_up=$(utc_now)" >> "$meta"
( nohup ./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/ops/probe.py --schema "$schema" \
    --stream "$stream" --folder "$folder" --minutes $((minutes + PROBE_EXTRA_MINUTES)) > "$out/probe.csv" \
    2> "$out/probe.stderr.log" < /dev/null & )
echo "at,container,cpu_pct,mem" > "$out/docker_stats.csv"
( while true; do
      t=$(utc_now)
      docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null \
          | grep -E "^(${KK_PROJECT}-|${KK_DB_CONTAINER})" | sed "s|^|$t,|; s|%||"
      sleep 2
  done >> "$out/docker_stats.csv" ) &
sampler=$!
# host and VM load, every 5 s: Windows total CPU % (all 8 logical CPUs; typeperf) and the WSL2
# VM's 1-minute load average (read in the Spark container, which shares the VM's kernel). A
# step whose containers look the same but runs slower can then be traced to the host.
echo "at,host_cpu_pct,vm_load1" > "$out/host_load.csv"
( while true; do
      t=$(utc_now)
      h=$(typeperf "\\Processor(_Total)\\% Processor Time" -sc 1 2>/dev/null | sed -n 's/^"[^"]*","\([0-9.]*\)".*/\1/p' | head -1)
      v=$(./scripts/dc.sh exec -T spark cut -d' ' -f1 /proc/loadavg 2>/dev/null)
      echo "$t,$h,$v"
      sleep 4
  done >> "$out/host_load.csv" ) &
hostsampler=$!
if [ "$defender" = yes ]; then
    powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/sample_defender.ps1 \
        -Out "$out/security_cpu.csv" -Seconds $(( (minutes + PROBE_EXTRA_MINUTES) * 60 )) \
        > "$out/security_cpu.stderr.log" 2>&1 &
    defsampler=$!
fi

# 2. generator
echo "gen_start=$(utc_now)" >> "$meta"
./scripts/generate.sh --cohort "$cohort" --out "$folder" --rate "$rate" --minutes "$minutes" $flash \
    > "$out/generator.log" 2>&1
gen_rc=$?
echo "gen_end=$(utc_now) gen_exit=$gen_rc" >> "$meta"

# 3. catch-up: until every file on disk is stored, at most CATCHUP_MAX_S
t0=$(date +%s)
caught=no line=""
while [ $(( $(date +%s) - t0 )) -lt "$CATCHUP_MAX_S" ]; do
    line=$(./scripts/dc.sh exec -T -e PYTHONPATH=/opt/kloudkart/jobs spark python3 /opt/kloudkart/jobs/ops/status.py \
           --schema "$schema" --stream "$stream" --folder "$folder")
    case "$line" in *" pending=0 "*) caught=yes; break ;; esac
    sleep 2
done
echo "caught_up=$caught catchup_s=$(( $(date +%s) - t0 )) at=$(utc_now)" >> "$meta"
echo "status_after: $line" >> "$meta"

# 4. stop, reconcile, summarise
sleep 3
kill "$sampler" "$hostsampler" 2>/dev/null; sampler="" hostsampler=""
if [ -n "$defsampler" ]; then kill "$defsampler" 2>/dev/null; defsampler=""; fi
./scripts/dc.sh exec -T spark pkill -f "/opt/kloudkart/jobs/ops/probe.py --schema $schema " || true
stop_engine
grep -E '^# ' "logs/${stream}.log" > "$out/job.log"
grep -E 'falling behind' "logs/${stream}.log" > "$out/trigger_overruns.log"
# reconcile.sh also writes its own stamped copy in evidence/reconcile/; meta.txt names it
./scripts/reconcile.sh "$schema" "$stream=$folder" > "$out/reconcile.txt" 2>&1
echo "reconcile_exit=$?" >> "$meta"
echo "reconcile_copy=$(ls -t evidence/reconcile/"${schema}"_*.txt 2>/dev/null | grep -v stderr | head -1)" >> "$meta"
# run as modules from jobs/ on the path: they share jobs/ops/load_stats.py
PYTHONPATH=jobs "$py" -m ops.latency_summary "$out/probe.csv" "logs/${stream}.log" --slice-minutes 1 \
    > "$out/latency_summary.txt"
PYTHONPATH=jobs "$py" -m ops.load_result "$out" \
    --spark-container "$KK_SPARK_CONTAINER" --db-container "$KK_DB_CONTAINER"
