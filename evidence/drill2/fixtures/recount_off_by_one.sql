-- recount_off_by_one.sql: a deliberately WRONG recount for test T3 (evidence/drill2/
-- tooling_test_20261219.md): views +1 in every category of the last minute. verify must
-- report FAIL naming those rows. Used on 19 Dec from a scratch copy; saved here 20 Dec so
-- the test can be re-run. Never used for a real rebuild.
SELECT coalesce(category, '(blank)')                      AS category,
       date_trunc('minute', event_time)                   AS minute,   -- session TIME ZONE is UTC
       count(*) FILTER (WHERE event_type = 'view') + CASE WHEN date_trunc('minute', event_time) = (SELECT max(date_trunc('minute', event_time)) FROM events) THEN 1 ELSE 0 END AS views,
       count(*) FILTER (WHERE event_type = 'cart_add')    AS cart_adds,
       count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
FROM events
GROUP BY 1, 2;
