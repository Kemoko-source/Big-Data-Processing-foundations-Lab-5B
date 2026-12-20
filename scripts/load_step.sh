#!/usr/bin/env bash
# load_step.sh <label> <rate> [--flash-sale] [--minutes M] [--engine spark|poller] [--interval S]:
# one load-test step, end to end. --engine poller runs the plain-Python poller (jobs/poller.py,
# the simpler design) instead of the Spark job, in the same container, polling every S seconds
# (default 5, the Spark trigger); everything else (probe, samplers, reconcile) is the same.
#   ./scripts/load_step.sh x3 79
#   ./scripts/load_step.sh x3flash 158 --flash-sale
# Folder /opt/kloudkart/landing/load_<label> (landing volume), schema load_<label>, stream
# load_<label>_v1, its own checkpoint. Steps, all logged to evidence/load/<label>/:
#   1. start the job and wait until it is up; start the outside probe (1 s polls), a docker
#      stats sampler (every 2 s: every kk05b container, CPU % of one core and memory) and a
#      host sampler (every 5 s: Windows total CPU %, the WSL2 VM's load average)
#   2. run the generator at --rate <rate> for M minutes (default 5) in its own container
#   3. wait for the job to store every file (catch-up), up to 10 minutes, and time it
#   4. stop the probe, the sampler and the job; reconcile; summarise; add the step's row to
#      evidence/load/results.md (jobs/ops/load_result.py)
set -uo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
if [ $# -lt 2 ]; then
    echo "usage: ./scripts/load_step.sh <label> <rate> [--flash-sale] [--minutes M] [--engine spark|poller] [--interval S]" >&2
    exit 2
fi
label="$1" rate="$2"; shift 2
flash="" minutes=5 engine=spark interval=5
while [ $# -gt 0 ]; do
    case "$1" in
        --flash-sale) flash="--flash-sale"; shift ;;
        --minutes) minutes="$2"; shift 2 ;;
        --engine) engine="$2"; shift 2 ;;
        --interval) interval="$2"; shift 2 ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
    esac
done
schema="load_${label}" stream="load_${label}_v1" folder="/opt/kloudkart/landing/load_${label}"
out="evidence/load/${label}"
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
mkdir -p "$out"
meta="$out/meta.txt"
echo "label=$label rate=$rate flash=${flash:+yes} minutes=$minutes schema=$schema stream=$stream folder=$folder engine=$engine interval=$interval" > "$meta"
./scripts/dc.sh exec -T spark sh -c 'echo "limits: cpu.max=$(cat /sys/fs/cgroup/cpu.max) memory.max=$(cat /sys/fs/cgroup/memory.max), engine '"$engine"', every '"$interval"' s (spark: master local[2]); landing and checkpoints on Docker volumes"' >> "$meta"

# 1. job, probe, sampler
./scripts/dc.sh exec -T spark mkdir -p "$folder"
if [ "$engine" = poller ]; then
    ./scripts/apply_sql.sh "$schema" > /dev/null
    mkdir -p logs
    ( nohup ./scripts/dc.sh exec -T -e PYTHONPATH=/opt/kloudkart/jobs spark python3 -u \
        /opt/kloudkart/jobs/poller.py --folder "$folder" --schema "$schema" --stream-name "$stream" \
        --interval-seconds "$interval" >> "logs/${stream}.log" 2>&1 < /dev/null & )
else
    ./scripts/start_job.sh "$schema" "$stream" "$folder" --trigger-seconds "$interval" || exit 1
fi
for _ in $(seq 1 30); do
    grep -q " start: folder=$folder " "logs/${stream}.log" 2>/dev/null && break
    sleep 2
done
sleep 5
echo "job_up=$(now)" >> "$meta"
( nohup ./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/ops/probe.py --schema "$schema" \
    --stream "$stream" --folder "$folder" --minutes $((minutes + 15)) > "$out/probe.csv" \
    2> "$out/probe.stderr.log" < /dev/null & )
echo "at,container,cpu_pct,mem" > "$out/docker_stats.csv"
( while true; do
      t=$(now)
      docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' 2>/dev/null \
          | grep -E '^(kk05b|kloudkart)' | sed "s|^|$t,|; s|%||"
      sleep 2
  done >> "$out/docker_stats.csv" ) &
sampler=$!
# host and VM load, every 5 s: Windows total CPU % (all 8 logical CPUs; typeperf) and the WSL2
# VM's 1-minute load average (read in the Spark container, which shares the VM's kernel). A
# step whose containers look the same but runs slower can then be traced to the host.
echo "at,host_cpu_pct,vm_load1" > "$out/host_load.csv"
( while true; do
      t=$(now)
      h=$(typeperf "\\Processor(_Total)\\% Processor Time" -sc 1 2>/dev/null | sed -n 's/^"[^"]*","\([0-9.]*\)".*/\1/p' | head -1)
      v=$(./scripts/dc.sh exec -T spark cut -d' ' -f1 /proc/loadavg 2>/dev/null)
      echo "$t,$h,$v"
      sleep 4
  done >> "$out/host_load.csv" ) &
hostsampler=$!

# 2. generator
echo "gen_start=$(now)" >> "$meta"
./scripts/generate.sh --cohort cohort_1 --out "$folder" --rate "$rate" --minutes "$minutes" $flash \
    > "$out/generator.log" 2>&1
echo "gen_end=$(now) gen_exit=$?" >> "$meta"

# 3. catch-up: until every file on disk is stored, at most 600 s
t0=$(date +%s)
caught=no
while [ $(( $(date +%s) - t0 )) -lt 600 ]; do
    line=$(./scripts/dc.sh exec -T spark python3 /opt/kloudkart/jobs/ops/status.py \
           --schema "$schema" --stream "$stream" --folder "$folder")
    case "$line" in *" pending=0 "*) caught=yes; break ;; esac
    sleep 2
done
echo "caught_up=$caught catchup_s=$(( $(date +%s) - t0 )) at=$(now)" >> "$meta"
echo "status_after: $line" >> "$meta"

# 4. stop, reconcile, summarise
sleep 3
kill "$sampler" "$hostsampler" 2>/dev/null
./scripts/dc.sh exec -T spark pkill -f "/opt/kloudkart/jobs/ops/probe.py --schema $schema " || true
if [ "$engine" = poller ]; then
    ./scripts/dc.sh exec -T spark pkill -f "jobs/poller.py .*--stream-name $stream " || true
    sleep 2
else
    ./scripts/stop_job.sh "$stream"
fi
grep -E '^# ' "logs/${stream}.log" > "$out/job.log"
grep -E 'falling behind' "logs/${stream}.log" > "$out/trigger_overruns.log"
./scripts/reconcile.sh "$schema" "$stream=$folder" > "$out/reconcile.txt" 2>&1
echo "reconcile_exit=$?" >> "$meta"
python jobs/ops/latency_summary.py "$out/probe.csv" "logs/${stream}.log" --slice-minutes 1 \
    > "$out/latency_summary.txt"
python jobs/ops/load_result.py "$out"
