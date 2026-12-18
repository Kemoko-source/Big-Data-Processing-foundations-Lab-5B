#!/usr/bin/env bash
# load_ladder.sh <label>:<rate>[:flash] ...: run load steps in order (scripts/load_step.sh) and
# stop after the first step that breaks: p99 over 30 s, no catch-up within 600 s, or the
# generator short of its target (its ceiling). A step flagged HOST PAUSED stops the ladder too.
#   ./scripts/load_ladder.sh x3flash_r2:158:flash r400:400 r1000:1000
#   LOAD_STEP_ARGS="--engine poller" ./scripts/load_ladder.sh p5_x1:26 p5_x3:79
set -uo pipefail
cd "$(dirname "$0")/.."
for step in "$@"; do
    IFS=: read -r label rate flash <<< "$step"
    echo "# $(date -u +%Y-%m-%dT%H:%M:%SZ) step $label rate $rate ${flash:+flash}"
    ./scripts/load_step.sh "$label" "$rate" ${flash:+--flash-sale} ${LOAD_STEP_ARGS:-} > "logs/load_${label}.out" 2>&1
    row=$(grep "^| $label |" evidence/load/results.md)
    echo "$row"
    case "$row" in
        *"p99 over 30 s"*|*"did not catch up"*|*"generator short"*|*"HOST PAUSED"*)
            echo "# stopped after $label: $(echo "$row" | awk -F'|' '{print $(NF-1)}')"; exit 0 ;;
    esac
done
echo "# all steps held"
