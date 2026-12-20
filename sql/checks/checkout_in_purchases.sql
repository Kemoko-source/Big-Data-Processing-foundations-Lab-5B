-- checkout_in_purchases.sql: stored purchases of one stream split by how the feed spelled the
-- event type. Read-only. Not a table definition: not applied by scripts/apply_sql.sh (that runs
-- sql/NN_*.sql only).
-- event_sources.line keeps each copy's raw line; field 7 is event_type. The spelling is
-- normalised as the job does (kloudkart/plain_rules.event_type: drop every non-letter, then
-- lower-case), so 'Check-Out ' would count as checkout too.
--   only_checkout: every copy of the event spelled checkout
--   any_checkout:  at least one copy did
-- Run (live run 1):
--   ./scripts/psql.sh -v schema=shopper -v stream=live_v1 -f - < sql/checks/checkout_in_purchases.sql
-- Output saved 20 Dec 2026 as evidence/diagnosis/checkout_in_purchases.txt, from the first
-- version of this query (schema and stream written in, the spelling only trimmed and
-- lower-cased; the feed has one spelling, 'checkout', so both give the same rows).
WITH spelling AS (
    SELECT event_key,
           bool_and(lower(regexp_replace(split_part(line, ',', 7), '[^A-Za-z]', '', 'g'))
                    = 'checkout') AS only_checkout,
           bool_or(lower(regexp_replace(split_part(line, ',', 7), '[^A-Za-z]', '', 'g'))
                   = 'checkout') AS any_checkout
    FROM :"schema".event_sources
    WHERE stream_name = :'stream'
    GROUP BY event_key
)
SELECT count(*) FILTER (WHERE s.only_checkout) AS events_only_checkout,
       round(sum(e.quantity * e.price_ghs) FILTER (WHERE s.only_checkout), 2)
           AS ghs_only_checkout,
       count(*) FILTER (WHERE s.any_checkout AND NOT s.only_checkout)
           AS events_checkout_and_other_spelling,
       count(*) AS purchases,
       round(sum(e.quantity * e.price_ghs), 2) AS ghs
FROM :"schema".events e
JOIN spelling s USING (event_key)
WHERE e.event_type = 'purchase' AND e.stream_name = :'stream';
