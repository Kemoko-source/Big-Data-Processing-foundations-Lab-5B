-- 02_scoreboard_checks.sql: rules on the scoreboard that 01_tables.sql did not state.
-- Applied after 01 by scripts/apply_sql.sh <schema>. Safe to re-run: each constraint is added
-- only if the table does not have it yet (a plain ALTER TABLE ADD CONSTRAINT would fail the
-- second time). Added 20 Dec 2026 from the pre-submission review.
--   scoreboard_counts_not_negative  counts only ever go up from 0 (the writer adds new events)
--   scoreboard_category_not_empty   a row with no category is stored as '(blank)', never ''
-- Adding a CHECK reads the whole table once to validate the rows already there.

\set ON_ERROR_STOP on
SET search_path = :"schema";

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'scoreboard'::regclass
                     AND conname = 'scoreboard_counts_not_negative') THEN
        ALTER TABLE scoreboard ADD CONSTRAINT scoreboard_counts_not_negative
            CHECK (views >= 0 AND cart_adds >= 0 AND purchases >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'scoreboard'::regclass
                     AND conname = 'scoreboard_category_not_empty') THEN
        ALTER TABLE scoreboard ADD CONSTRAINT scoreboard_category_not_empty
            CHECK (category <> '');
    END IF;
END
$$;
