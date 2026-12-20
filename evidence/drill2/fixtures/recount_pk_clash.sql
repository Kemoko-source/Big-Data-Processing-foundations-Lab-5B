-- recount_pk_clash.sql: a deliberately WRONG recount for test T11: two rows with the same
-- (category, minute), so the INSERT hits the scoreboard's primary key. rebuild must fail and
-- roll the whole transaction back. Used on 19 Dec from a scratch copy; saved here 20 Dec.
-- Never used for a real rebuild.
SELECT 'x' AS category, date_trunc('minute', min(event_time)) AS minute, 1 AS views, 0 AS cart_adds, 0 AS purchases FROM events UNION ALL SELECT 'x', date_trunc('minute', min(event_time)), 2, 0, 0 FROM events;
