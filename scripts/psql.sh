#!/usr/bin/env bash
# psql.sh [psql args...]: psql inside the db container, as the database's own user. The
# password never passes through this shell: psql connects over the container's local socket.
#   ./scripts/psql.sh                                  # interactive
#   ./scripts/psql.sh -c "SELECT count(*) FROM shopper.events"
#   ./scripts/psql.sh -f /dev/stdin < sql/01_tables.sql
set -euo pipefail
export MSYS_NO_PATHCONV=1
tty=-T; [ -t 0 ] && [ $# -eq 0 ] && tty=
exec "$(dirname "$0")/dc.sh" exec $tty db \
    sh -c 'exec psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 "$@"' psql "$@"
