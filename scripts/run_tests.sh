#!/usr/bin/env bash
# run_tests.sh: apply sql/ to the throwaway schema test_unit, then run jobs/tests/test_pipeline.py
# in the Spark container. Output, stamped with limits and UTC time, goes to
# evidence/tests/test_pipeline.txt. Exit code 0 only if every check passed.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
mkdir -p evidence/tests
out=evidence/tests/test_pipeline.txt
./scripts/apply_sql.sh test_unit > /dev/null
{
    echo "# tests: started $(date -u +%Y-%m-%dT%H:%M:%SZ), schema test_unit"
    ./scripts/dc.sh exec -T spark sh -c 'echo "# limits: memory.max=$(cat /sys/fs/cgroup/memory.max) cpu.max=$(cat /sys/fs/cgroup/cpu.max), master local[2]"'
    ./scripts/submit.sh tests/test_pipeline.py test_unit 2> evidence/tests/test_pipeline.stderr.log
    echo "# tests: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | tee "$out"
grep -q '^# ALL PASSED' "$out"
