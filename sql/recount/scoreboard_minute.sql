-- scoreboard_minute.sql: the scoreboard recounted from events. The same query is check R8 of
-- jobs/reconcile.py (its copy is jobs/kloudkart/recount.py, because sql/ is not mounted in the
-- Spark container); jobs/tests/test_recount_in_sync.py checks the two are the same query.
-- Not a table definition and not applied by scripts/apply_sql.sh (that runs sql/NN_*.sql
-- only): it is read by jobs/ops/scoreboard_switch.py, which runs it inside its own transaction
-- with search_path set to the schema, e.g.
--   ./scripts/scoreboard_switch.sh verify --schema live4 --table scoreboard \
--       --recount-sql sql/recount/scoreboard_minute.sql
--
-- Rules for a recount file: one SELECT over events; column names equal the target table's
-- (its other columns, here updated_at, take their DEFAULT); key columns unique and never NULL;
-- counted columns numeric.
--
-- Drill 2 (runbook.md section 8): for the instructor's change to the aggregation, write
--   sql/NN_<new table>.sql       creates the new table (committed SQL, IF NOT EXISTS), applied
--                                with ./scripts/apply_sql.sh <schema>
--   sql/recount/<new table>.sql  the new aggregation recounted from events, used by
--                                scoreboard_switch.sh rebuild (history for the day so far) and
--                                verify (the switch-over proof)
SELECT coalesce(nullif(category, ''), '(blank)')          AS category,
       date_trunc('minute', event_time, 'UTC')            AS minute,
       count(*) FILTER (WHERE event_type = 'view')        AS views,
       count(*) FILTER (WHERE event_type = 'cart_add')    AS cart_adds,
       count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
FROM events
GROUP BY 1, 2;
