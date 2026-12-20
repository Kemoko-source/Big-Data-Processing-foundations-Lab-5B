#!/usr/bin/env bash
# counts.sh <schema>: one line of the totals a re-upload must not change (events, scoreboard,
# purchases, revenue) and the ones it should (sources, files, batches), with the UTC time.
set -euo pipefail
cd "$(dirname "$0")/.."
. scripts/lib.sh
s="${1:?usage: ./scripts/counts.sh <schema>}"
valid_name schema "$s"      # the schema is written into the SQL text below
./scripts/psql.sh -Atc "SELECT 'at=' || to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"')
  || ' events=' || (SELECT count(*) FROM $s.events)
  || ' purchase_events=' || (SELECT count(*) FROM $s.events WHERE event_type = 'purchase')
  || ' purchase_ghs=' || (SELECT coalesce(sum(quantity * price_ghs), 0) FROM $s.events WHERE event_type = 'purchase')
  || ' scoreboard_views=' || (SELECT coalesce(sum(views), 0) FROM $s.scoreboard)
  || ' scoreboard_cart_adds=' || (SELECT coalesce(sum(cart_adds), 0) FROM $s.scoreboard)
  || ' scoreboard_purchases=' || (SELECT coalesce(sum(purchases), 0) FROM $s.scoreboard)
  || ' scoreboard_cells=' || (SELECT count(*) FROM $s.scoreboard)
  || ' event_sources=' || (SELECT count(*) FROM $s.event_sources)
  || ' quarantine_rows=' || (SELECT count(*) FROM $s.quarantine)
  || ' files=' || (SELECT count(*) FROM $s.batch_files)
  || ' batches=' || (SELECT count(*) FROM $s.batch_ledger)"
