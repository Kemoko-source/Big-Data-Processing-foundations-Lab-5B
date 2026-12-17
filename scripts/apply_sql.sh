#!/usr/bin/env bash
# apply_sql.sh [schema]: create (or check) every table the job writes, by running sql/NN_*.sql
# in order inside the db container. Safe to re-run: the files use IF NOT EXISTS.
# Default schema: shopper (the live feed). Each load-test step uses its own schema.
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

schema="${1:-shopper}"
for f in $(printf '%s\n' sql/[0-9]*.sql | sort); do
    echo "-- $f (schema $schema)"
    ./scripts/psql.sh -q -v schema="$schema" -f - < "$f"
done
./scripts/psql.sh -Atc "SELECT '-- tables in $schema: ' || string_agg(table_name, ', ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = '$schema'"
