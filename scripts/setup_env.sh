#!/usr/bin/env bash
# setup_env.sh <cohort>: create .env from the provided .env.example, with one random
# password used for both POSTGRES_PASSWORD and PGPASSWORD, the cohort name the generator
# is seeded with, SPARK_UI_PORT=4042 (05A's container holds 4040-4041 on this machine), and
# the landing and checkpoint folders on Docker volumes (ADR-004: on the Windows bind mount,
# finding new files took seconds per batch).
# Does nothing if .env already exists. The password is never printed.
# Exit code: 0 created (or already there), 2 usage, 5 no host Python.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh

cohort="${1:-}"
if [ -z "$cohort" ]; then
    echo "usage: ./scripts/setup_env.sh <cohort name exactly as given>" >&2
    exit 2
fi
if [ -f .env ]; then
    echo ".env already exists; left unchanged."
    exit 0
fi

py="$(find_python)" || { echo "no Python ${KK_MIN_PY}+ on the host (tried python3, python, py)" >&2; exit 5; }
pw=$("$py" -c "import secrets; print(secrets.token_hex(24))")
umask 077
# The provided file has CRLF line endings: strip them so no value ends in \r.
sed -e 's/\r$//' \
    -e "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=${pw}/" \
    -e "s/^PGPASSWORD=.*/PGPASSWORD=${pw}/" \
    -e "s/^SPARK_UI_PORT=.*/SPARK_UI_PORT=4042/" \
    -e "s/^LANDING_DIR=.*/# Docker volume, not the Windows folder: decisions\/ADR-004 (evidence\/listing\/).\nLANDING_DIR=spark_landing/" \
    -e "s/^CHECKPOINT_DIR=.*/# Docker volume too: decisions\/ADR-004 (evidence\/live3\/).\nCHECKPOINT_DIR=spark_checkpoints/" \
    "resources Module 5B/.env.example" > .env
printf '\n# The generator seed (event_generator.py --cohort), as given by the instructor.\nCOHORT=%s\n' \
    "$cohort" >> .env
echo ".env created for cohort '${cohort}' with a random database password (not shown)."
