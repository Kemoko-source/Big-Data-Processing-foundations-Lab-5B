#!/usr/bin/env bash
# load_ladder.sh <label>:<rate>[:flash] ...: run load steps in order (scripts/load_step.sh) and
# stop after the first step that breaks: p99 over 30 s, no catch-up within 600 s, or the
# generator short of its target (its ceiling). A step flagged HOST PAUSED stops the ladder too,
# and so does a step that ends without a row in evidence/load/results.md (it failed: see its
# output file).
#   ./scripts/load_ladder.sh x3flash_r4:158:flash r400_r2:400 r1000_r4:1000
#   LOAD_STEP_ARGS="--engine poller" ./scripts/load_ladder.sh p5_x1_r2:26 p5_x3_r2:79
# Each step's own output: logs/load_<label>_<UTC>.out.
# Exit code: 0 every step ran and held, 1 a step broke the target or produced no result row.
# No -e: a step's non-zero exit is judged from its results.md row (or its missing row) below.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
mkdir -p logs
for step in "$@"; do
    IFS=: read -r label rate flash <<< "$step"
    stepout="logs/load_${label}_$(utc_stamp).out"
    echo "# $(utc_now) step $label rate $rate ${flash:+flash} (output: $stepout)"
    # LOAD_STEP_ARGS is split into words on purpose (several options)
    ./scripts/load_step.sh "$label" "$rate" ${flash:+--flash-sale} ${LOAD_STEP_ARGS:-} > "$stepout" 2>&1
    rc=$?
    row=$(grep "^| $label |" evidence/load/results.md 2>/dev/null | tail -1)
    if [ -z "$row" ]; then
        echo "# stopped: step $label produced no result row (load_step.sh exit $rc); see $stepout"
        exit 1
    fi
    echo "$row"
    case "$row" in
        *"p99 over 30 s"*|*"did not catch up"*|*"generator short"*|*"HOST PAUSED"*)
            echo "# stopped after $label: $(echo "$row" | awk -F'|' '{print $(NF-1)}')"; exit 1 ;;
    esac
done
echo "# all steps held"
