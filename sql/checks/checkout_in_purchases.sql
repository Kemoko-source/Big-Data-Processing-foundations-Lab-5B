-- checkout_in_purchases.sql: stored purchases of live run 1 (schema shopper, stream live_v1) split by
-- how the feed spelled the event type. Read-only. event_sources.line keeps each copy's raw line;
-- field 7 is event_type. all_co: every copy spelled checkout. Not a table definition: not applied
-- by scripts/apply_sql.sh (that runs sql/NN_*.sql only). Run:
--   ./scripts/psql.sh -f - < sql/checks/checkout_in_purchases.sql
-- Output saved 20 Dec 2026 as evidence/diagnosis/checkout_in_purchases.txt (line 3 holds this query).
WITH s AS (SELECT event_key, bool_and(lower(trim(split_part(line, ',', 7))) = 'checkout') AS all_co, bool_or(lower(trim(split_part(line, ',', 7))) = 'checkout') AS any_co FROM shopper.event_sources WHERE stream_name = 'live_v1' GROUP BY event_key) SELECT count(*) FILTER (WHERE s.all_co) AS events_only_checkout, round(sum(e.quantity * e.price_ghs) FILTER (WHERE s.all_co), 2) AS ghs_only_checkout, count(*) FILTER (WHERE s.any_co AND NOT s.all_co) AS events_checkout_and_other_spelling, count(*) AS purchases, round(sum(e.quantity * e.price_ghs), 2) AS ghs FROM shopper.events e JOIN s USING (event_key) WHERE e.event_type = 'purchase' AND e.stream_name = 'live_v1';
