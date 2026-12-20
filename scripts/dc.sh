#!/usr/bin/env bash
# dc.sh <compose args...>: run docker compose on the provided (unmodified) compose file plus
# our override, with the repo-root .env. Example: ./scripts/dc.sh up -d --build
#
# -p kk05b fixes the project name, so container and volume names do not depend on the folder
# (KK05B_PROJECT overrides it, only for a fresh-clone test beside the real stack: own
# containers, own empty volumes; the database's container_name is fixed by the provided file,
# so the real stack must be down meanwhile)
# name and do not collide with 05A's kk05a project. --project-directory makes ./landing,
# ./checkpoints and ./jobs in the provided file resolve to the repo root, not the bundle.
set -euo pipefail
export MSYS_NO_PATHCONV=1   # Git Bash: keep container paths like /opt/kloudkart as they are

# pwd -W gives C:/... on Git Bash (needed because path conversion is off above).
root="$(cd "$(dirname "$0")/.." && { pwd -W 2>/dev/null || pwd; })"
bundle="$root/resources Module 5B"   # the provided bundle, unmodified

if [ ! -f "$root/.env" ]; then
    echo ".env not found; run ./scripts/setup_env.sh <cohort> first." >&2
    exit 1
fi

# "exec ... spark" must reach the Spark service's own container. When it is down, docker compose
# exec silently picks a one-off container of the same service instead (the freshness alert's,
# started by start_alert.sh with "run"): a job started there dies with the alert, and a status
# check run there reports on the wrong place. Found in the drill 1 rehearsal (19 Dec): refuse.
if [ "${1:-}" = exec ]; then
    for a in "$@"; do
        if [ "$a" = spark ]; then
            if [ "$(docker inspect -f '{{.State.Running}}' ${KK05B_PROJECT:-kk05b}-spark-1 2>/dev/null)" != true ]; then
                echo "dc.sh: the Spark container ${KK05B_PROJECT:-kk05b}-spark-1 is not running." \
                     "Start it: ./scripts/dc.sh up -d spark (runbook section 5)" >&2
                exit 4
            fi
            break
        fi
    done
fi

exec docker compose -p "${KK05B_PROJECT:-kk05b}" --project-directory "$root" --env-file "$root/.env" \
    -f "$bundle/docker-compose.yml" -f "$root/docker/compose.override.yml" "$@"
