-- recount_dupkeys.sql: a deliberately WRONG recount for test T7 (evidence/drill2/
-- tooling_test_20261219.md): one row per event, so the key column category repeats. verify
-- must report FAIL with the repeated keys and not compare rows. Never used for a real rebuild.
-- Used on 19 Dec from a scratch copy; saved here 20 Dec, and re-run then (T7b).
SELECT category, 1 AS views FROM events;
