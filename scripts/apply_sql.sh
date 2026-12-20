#!/usr/bin/env bash
# apply_sql.sh [schema]: create every table the job writes that is missing, by running
# sql/NN_*.sql in order inside the db container. Safe to re-run: the files use IF NOT EXISTS,
# so an existing table is left as it is, even if its definition in sql/ has changed since (a
# changed definition needs a new numbered file that alters the table, or a new schema).
# Default schema: shopper (the live feed). Each load-test step uses its own schema.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh

schema="${1:-shopper}"
valid_name schema "$schema"   # the schema is written into SQL text
while IFS= read -r f; do
    echo "-- $f (schema $schema)"
    ./scripts/psql.sh -q -v schema="$schema" -f - < "$f"
done < <(printf '%s\n' sql/[0-9]*.sql | sort)
./scripts/psql.sh -Atc "SELECT '-- tables in $schema: ' || string_agg(table_name, ', ' ORDER BY table_name) FROM information_schema.tables WHERE table_schema = '$schema'"
