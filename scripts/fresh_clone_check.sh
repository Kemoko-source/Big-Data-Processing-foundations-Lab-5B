#!/usr/bin/env bash
# fresh_clone_check.sh <cohort> [feed_minutes]: the fresh-clone check, run INSIDE a fresh clone
# of the repo (never in the working repo), with its own compose project so it gets its own
# containers and its own empty volumes:
#   git clone <repo url> ~/dev/lab5b_fresh_clone && cd ~/dev/lab5b_fresh_clone
#   KK05B_PROJECT=kk05bclone ./scripts/fresh_clone_check.sh cohort_1
# It follows README.md "Set up from a fresh clone" and "Run it" step by step: setup_env.sh, the
# stack up and built, run_tests.sh, the generator at normal pace for feed_minutes (default 4)
# with the job and the alert on it, a whole re-upload of that feed (--replay into the same
# folder), counts before and after (events, scoreboard, purchases and revenue must not change),
# reconcile, and a check that the clone's password appears in no file but .env (the value is
# never printed).
# Log: evidence/fresh_clone/<UTC start>/fresh_clone.log in the clone, starting with the commit
# checked, whether the clone had local changes, the clone folder and KK05B_PROJECT.
# Refuses to run with the real stack's project name (kk05b), with an existing .env (not a fresh
# clone), or while the real stack's database container exists: the provided compose file fixes
# its container_name, so the real stack must be down first (./scripts/dc.sh down, never -v).
# Exit code: 0 the check ran to the end (read the log for PASS/FAIL), 2 refused.
# Written down 20 Dec 2026 from the commands of the check run on 20 Dec at 00:11Z
# (evidence/fresh_clone/20261220T001145Z/), which were run by hand from a scratch script.
# No -e: every step must run and log its own exit code, even after one fails.
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
cohort="${1:?usage: KK05B_PROJECT=<name> ./scripts/fresh_clone_check.sh <cohort> [feed_minutes]}"
minutes="${2:-4}"
if [ "$KK_PROJECT" = kk05b ]; then
    echo "refused: set KK05B_PROJECT to a project name of its own (e.g. kk05bclone), not the real stack's kk05b" >&2
    exit 2
fi
if [ -e .env ]; then
    echo "refused: .env exists here, so this is not a fresh clone" >&2; exit 2
fi
if [ -n "$(docker ps -aq --filter "name=^${KK_DB_CONTAINER}\$")" ]; then
    echo "refused: container $KK_DB_CONTAINER exists (the real stack?). Bring it down first: ./scripts/dc.sh down (in the real repo; never -v)" >&2
    exit 2
fi
stamp="$(utc_stamp)"
out="evidence/fresh_clone/${stamp}"
mkdir -p "$out"
log="$out/fresh_clone.log"
live=/opt/kloudkart/landing/live
step() { echo; echo "=== $(utc_now) $*"; }
{
    echo "# fresh-clone check started $(utc_now)"
    echo "# commit: $(git rev-parse HEAD 2>/dev/null || echo 'not a git checkout')"
    echo "# local changes in the clone before the check: $(git status --porcelain 2>/dev/null | wc -l) file(s)"
    echo "# clone folder: ${PWD/#$HOME/~}"
    echo "# KK05B_PROJECT=$KK_PROJECT, cohort $cohort, feed $minutes min"

    step "README: ./scripts/setup_env.sh $cohort"; ./scripts/setup_env.sh "$cohort"; echo "exit $?"
    grep -E '^(LANDING_DIR|CHECKPOINT_DIR|SPARK_UI_PORT|COHORT)=' .env

    step "README: ./scripts/dc.sh up -d --build"; t0=$(date +%s)
    ./scripts/dc.sh up -d --build 2>&1 | grep -v -E '^\s*#|Pulling|Waiting|Downloading|Extracting' | tail -8
    echo "exit ${PIPESTATUS[0]} after $(( $(date +%s) - t0 )) s"
    docker ps --format '{{.Names}} {{.Status}}' | grep -E "^(${KK_PROJECT}-|${KK_DB_CONTAINER})"
    docker volume ls --format '{{.Name}}' | grep "^${KK_PROJECT}_"
    echo "# $(limits_line)"

    step "README: ./scripts/run_tests.sh"; ./scripts/run_tests.sh 2>&1 | tail -3; echo "exit ${PIPESTATUS[0]}"

    step "README Run it: feed ($minutes min, normal pace), job, alert"
    ( ./scripts/generate.sh --cohort "$cohort" --out "$live" --minutes "$minutes" > "$out/gen_live.log" 2>&1 & )
    sleep 8
    ./scripts/start_job.sh shopper live_v1 "$live"; echo "exit $?"
    ./scripts/start_alert.sh shopper live_v1 "$live" | head -1
    sleep 150
    step "job_status after 2.5 min"; ./scripts/job_status.sh shopper live_v1 "$live" | head -2; echo "exit ${PIPESTATUS[0]}"
    while [ -n "$(docker ps -q --filter "name=${KK_PROJECT}-spark-run")" ]; do sleep 5; done
    echo "$(utc_now) feed finished: $(tail -2 "$out/gen_live.log" | head -1)"; sleep 20
    step "counts before the re-upload"; ./scripts/counts.sh shopper

    step "whole re-upload of the feed (generator --replay into the same folder)"
    ./scripts/generate.sh --replay "$live" --out "$live" > "$out/gen_replay.log" 2>&1; echo "exit $?"
    tail -2 "$out/gen_replay.log" | head -1
    sleep 45
    step "counts after the re-upload (events, scoreboard, purchases, revenue must not change)"; ./scripts/counts.sh shopper
    step "job_status"; ./scripts/job_status.sh shopper live_v1 "$live" | head -2
    step "stop alert and job"; ./scripts/stop_alert.sh live_v1; ./scripts/stop_job.sh live_v1
    step "README: reconcile"
    ./scripts/reconcile.sh shopper "live_v1=$live" 2>&1 | grep -E '^(PASS|FAIL|#)'; echo "exit ${PIPESTATUS[0]}"
    step "alert log"; grep -E 'SENT|started' logs/alert_live_v1.log
    step "secrets: the clone's password value in any file of the clone except .env (value not printed)"
    pw="$(sed -n 's/^PGPASSWORD=//p' .env | tr -d '\r')"
    echo "files containing it: $(grep -rl --exclude=.env --exclude-dir=.git -F "$pw" . 2>/dev/null | wc -l)"
    unset pw
    step "done"
} > "$log" 2>&1
echo "fresh-clone check finished; log: $log (copy $out back to the working repo as evidence)"
