#!/usr/bin/env bash
# drill_supervisor_docker.sh [out_dir]: end-to-end drill of the supervisor's two decisions
# that the live drills cannot reach without stopping Docker Desktop for the whole machine:
#   WAIT        Docker not answering: the supervisor must wait, count nothing, restart nothing
#   STAND_DOWN  Docker back but the Spark container removed: the supervisor must leave
# It runs the real scripts/supervise.sh (and through it start_job.sh, dc.sh and
# jobs/ops/supervisor_rules.py), with only the "docker" command replaced by a stub first on
# PATH. The stub answers like Docker does in each state; a state file switches it from "not
# answering" to "answering, container gone" partway through, as when Docker Desktop comes back
# after the stack was removed. No real container, volume or file in landing/ is touched; the
# stream name is drill_docker_<stamp>, so its lock and log files are its own.
# Evidence: <out_dir>/drill_<UTC stamp>.txt (default out_dir evidence/supervisor_drill/docker).
# Exit code 0 only if the supervisor logged WAIT, never restarted, then logged STAND_DOWN and
# exited by itself.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
out_dir="${1:-evidence/supervisor_drill/docker}"
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
stream="drill_docker_${stamp,,}"
out="$out_dir/drill_${stamp}.txt"
mkdir -p "$out_dir" logs

py="$(find_python)" || { echo "no Python ${KK_MIN_PY}+ on the host (tried python3, python, py)" >&2; exit 5; }

stub_dir="$(mktemp -d)"
state_file="$stub_dir/state"          # down | removed
echo down > "$state_file"
cat > "$stub_dir/docker" <<EOF
#!/usr/bin/env bash
# Stub of the docker CLI for the drill. Every call is logged.
echo "\$(date -u +%H:%M:%S) docker \$* (state \$(cat "$state_file"))" >> "$stub_dir/calls.log"
case "\$(cat "$state_file")" in
    down)    echo "Cannot connect to the Docker daemon (drill stub)" >&2; exit 1 ;;
    removed) case "\$1" in
                 info) exit 0 ;;
                 *) echo "Error: No such object (drill stub)" >&2; exit 1 ;;
             esac ;;
esac
EOF
chmod +x "$stub_dir/docker"

log="logs/supervisor_${stream}.log"
{
    echo "# supervisor Docker drill: started $(date -u +%Y-%m-%dT%H:%M:%SZ), stream $stream"
    echo "# real scripts/supervise.sh; only the docker command is a stub (first on PATH)"
    echo "# settings: SUP_POLL_S=2 SUP_START_GRACE_S=1 SUP_BACKOFF_S=2 (shortened for the drill)"
    echo "# phase 1: Docker not answering (stub state down) for 20 s"
} > "$out"

PATH="$stub_dir:$PATH" KK_PY="$py" SUP_POLL_S=2 SUP_START_GRACE_S=1 SUP_BACKOFF_S=2 \
    "$BASH" ./scripts/supervise.sh drill "$stream" /opt/kloudkart/landing/drill_none \
    >> "$log" 2>&1 < /dev/null &
sup_pid=$!
sleep 20
echo "# phase 2: $(date -u +%Y-%m-%dT%H:%M:%SZ) Docker answers again, the Spark container is gone (stub state removed)" >> "$out"
echo removed > "$state_file"
exited=no
for _ in $(seq 1 15); do
    sleep 2
    if ! kill -0 "$sup_pid" 2>/dev/null; then exited=yes; break; fi
done
if [ "$exited" = no ]; then
    kill "$sup_pid" 2>/dev/null || true
    echo "# the supervisor had not exited 30 s after phase 2: stopped by the drill" >> "$out"
fi
{
    echo "# supervisor exited by itself: $exited"
    echo "# --- $log"
    cat "$log"
    echo "# --- docker calls the stub answered: $(wc -l < "$stub_dir/calls.log")"
    echo "# --- verdict"
} >> "$out"
waits=$(grep -c ' WAIT ' "$log" || true)
restarts=$(grep -cE ' (RESTART|CONTAINER_UP|STARTED) ' "$log" || true)
stand_down=$(grep -c ' STAND_DOWN ' "$log" || true)
ok=yes
check() { if [ "$2" = yes ]; then echo "PASS  $1" >> "$out"; else echo "FAIL  $1" >> "$out"; ok=no; fi; }
check "WAIT logged while Docker was not answering ($waits)" "$([ "$waits" -ge 1 ] && echo yes || echo no)"
check "no restart, container start or job start attempted ($restarts)" "$([ "$restarts" -eq 0 ] && echo yes || echo no)"
check "STAND_DOWN logged once Docker answered with the container gone ($stand_down)" "$([ "$stand_down" -ge 1 ] && echo yes || echo no)"
check "the supervisor exited by itself after STAND_DOWN" "$exited"
rm -f "logs/supervisor_${stream}.pid"
rm -rf "$stub_dir"
echo "# ended $(date -u +%Y-%m-%dT%H:%M:%SZ): $([ "$ok" = yes ] && echo 'DRILL PASSED' || echo 'DRILL FAILED')" >> "$out"
cat "$out"
[ "$ok" = yes ]
