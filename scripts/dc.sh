#!/usr/bin/env bash
# dc.sh <compose args...>: run docker compose on the provided (unmodified) compose file plus
# our override, with the repo-root .env. Example: ./scripts/dc.sh up -d --build
#
# -p kk05b fixes the project name, so container and volume names do not depend on the folder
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

exec docker compose -p kk05b --project-directory "$root" --env-file "$root/.env" \
    -f "$bundle/docker-compose.yml" -f "$root/docker/compose.override.yml" "$@"
