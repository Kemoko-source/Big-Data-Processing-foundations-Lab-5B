-- hold_events_lock.sql: the instructor's side of the container-kill drill, attempt 2
-- (evidence/drill1_container_kill_write/). Holds a lock on <schema>.events for <seconds>, so
-- the job's next write transaction opens and then waits inside it; drill_container_kill.sh
-- kills the container while that transaction is open. SHARE ROW EXCLUSIVE blocks the job's
-- INSERT but not reads. Not a table definition: not applied by scripts/apply_sql.sh. Run it in
-- the background, then start the kill script (both are the commands that produced the evidence):
--   ./scripts/psql.sh -v schema=ckill -v seconds=15 -f - < sql/drills/hold_events_lock.sql \
--       > evidence/drill1_container_kill_write/instructor_lock.txt &
--   ./scripts/drill_container_kill.sh ckill ckill_v1 60 \
--       > evidence/drill1_container_kill_write/instructor_container_kill_2.txt
-- Written down 20 Dec 2026 from the statements run by hand on 20 Dec at 01:33Z (their output
-- is instructor_lock.txt).
BEGIN;
LOCK TABLE :"schema".events IN SHARE ROW EXCLUSIVE MODE;
SELECT clock_timestamp() AT TIME ZONE 'UTC' AS lock_taken_utc;
SELECT pg_sleep(:seconds);
SELECT clock_timestamp() AT TIME ZONE 'UTC' AS lock_released_utc;
COMMIT;
