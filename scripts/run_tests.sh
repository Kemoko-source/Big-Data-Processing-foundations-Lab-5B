#!/usr/bin/env bash
# run_tests.sh [schema] [out_dir]: run the four test suites (three in the Spark container, one on
# the host), each to its
# own file stamped with the UTC start time, so an earlier run's evidence is never overwritten:
#   <out_dir>/test_pipeline_<stamp>.txt          (+ .stderr.log)  transform and writer, Spark
#   <out_dir>/test_freshness_alert_<stamp>.txt   the alert's rules, fake clock
#   <out_dir>/test_supervisor_rules_<stamp>.txt  the supervisor's rules, fake clock
#   <out_dir>/test_recount_in_sync_<stamp>.txt   reconcile's recount = sql/recount/'s (host)
# Defaults: schema test_unit, out_dir evidence/tests. The schema's tables are created from sql/
# first and then EMPTIED by the test, so only a schema named test_* is accepted (never shopper
# or a load-test schema). Each file starts with the limits and the UTC times.
# Exit code 0 only if every suite passed.
#   ./scripts/run_tests.sh
#   ./scripts/run_tests.sh test_unit2 evidence/tests
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
schema="${1:-test_unit}"
out_dir="${2:-evidence/tests}"
if [[ ! "$schema" =~ ^test_[a-z0-9_]+$ ]]; then
    echo "run_tests.sh: schema '$schema' refused: the tests empty it, so it must be named test_<a-z0-9_>" >&2
    exit 2
fi
stamp="$(date -u +%Y%m%dT%H%M%SZ)"
mkdir -p "$out_dir"
./scripts/apply_sql.sh "$schema" > /dev/null

header() {   # $1: suite name
    echo "# $1: started $(date -u +%Y-%m-%dT%H:%M:%SZ), schema $schema"
    echo "# $(limits_line)"
}
failed=0

out="$out_dir/test_pipeline_${stamp}.txt"
{
    header test_pipeline
    ./scripts/submit.sh tests/test_pipeline.py "$schema" 2> "$out_dir/test_pipeline_${stamp}.stderr.log" || true
    echo "# test_pipeline: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | tee "$out"
grep -q '^# ALL PASSED' "$out" || failed=$((failed + 1))

for suite in test_freshness_alert test_supervisor_rules; do
    out="$out_dir/${suite}_${stamp}.txt"
    {
        header "$suite"
        ./scripts/dc.sh exec -T -w /opt/kloudkart/jobs spark python3 -m "tests.$suite" 2>&1 || true
        echo "# $suite: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
    } | tee "$out"
    grep -qE '^# ([0-9]+)/\1 passed' "$out" || failed=$((failed + 1))
done

# The recount sync test runs on the host: it reads sql/recount/, which is not mounted in the
# Spark container.
suite=test_recount_in_sync
out="$out_dir/${suite}_${stamp}.txt"
py="$(find_python)" || { echo "run_tests.sh: no host Python $KK_MIN_PY+ for $suite" >&2; exit 5; }
{
    echo "# $suite: started $(date -u +%Y-%m-%dT%H:%M:%SZ), on the host: $("$py" --version 2>&1)"
    (cd jobs && "$py" -m "tests.$suite") 2>&1 || true
    echo "# $suite: ended $(date -u +%Y-%m-%dT%H:%M:%SZ)"
} | tee "$out"
grep -qE '^# ([0-9]+)/\1 passed' "$out" || failed=$((failed + 1))

echo "# run_tests.sh: $((4 - failed))/4 suites passed; evidence $out_dir/*_${stamp}.txt"
[ "$failed" -eq 0 ]
