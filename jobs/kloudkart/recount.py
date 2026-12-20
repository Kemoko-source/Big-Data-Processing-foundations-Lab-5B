"""recount.py: the scoreboard recounted from events, the one definition used by reconcile.py
(check R8). Standard library only.

The same SELECT is in sql/recount/scoreboard_minute.sql, the file scripts/scoreboard_switch.sh
feeds to jobs/ops/scoreboard_switch.py (sql/ is not mounted in the Spark container, so the
job cannot read that file). jobs/tests/test_recount_in_sync.py checks the two are the same
query; run it after changing either.

A row with no category, or a category that is empty after cleaning (a label of spaces only),
counts under feed_contract.BLANK_CATEGORY, as the writer stores it. Minutes are truncated in
UTC explicitly, so the result does not depend on the session's time zone.
"""
from kloudkart.feed_contract import BLANK_CATEGORY

SCOREBOARD_RECOUNT = f"""\
SELECT coalesce(nullif(category, ''), '{BLANK_CATEGORY}')          AS category,
       date_trunc('minute', event_time, 'UTC')            AS minute,
       count(*) FILTER (WHERE event_type = 'view')        AS views,
       count(*) FILTER (WHERE event_type = 'cart_add')    AS cart_adds,
       count(*) FILTER (WHERE event_type = 'purchase')    AS purchases
FROM events
GROUP BY 1, 2"""
