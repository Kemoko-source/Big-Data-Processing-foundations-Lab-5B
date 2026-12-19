# Drill 2 tooling test, 2026-12-19 18:38-18:41Z

Tooling: `scripts/scoreboard_switch.sh` -> `jobs/ops/scoreboard_switch.py`, recount `sql/recount/scoreboard_minute.sql`.
No job running (checked in the Spark container first). Read-only tests on `live4` (run 4, stopped);
tests that write ran only on `test_poller` (the poller's dev-feed comparison schema, scratch).
Each run's own output is the `evidence/drill2/<subcommand>_<schema>_<UTC>.txt` file of the same minute.
Machine: Spark container 2 CPU / 4 GB, PostgreSQL 16 container (no limit); timings are not the point here.

| # | test | expected | result |
|---|---|---|---|
| T1 | cutover, live4 / live4_v1 | JSON of the cut-over point | batch 239 (240 batches), 30,998 events (26,072 view, 4,058 cart_add, 868 purchase); scoreboard 293 rows, same totals; exit 0 |
| T2 | verify live4 scoreboard vs recount | PASS | PASS, 0 rows differ; 293 rows each side; exit 0 |
| T3 | verify with a recount deliberately +1 view in the last minute | FAIL naming those rows | FAIL, 4 rows differ: the 4 categories of minute 16:36, each views +1; exit 1 |
| T4 | rebuild --table events | refused | "refusing to rebuild events: it is one of the job's own tables"; exit 2 |
| T5 | verify a missing table | refused | "table live4.no_such_table does not exist; create it with a numbered sql/NN_*.sql file ..."; exit 2 |
| T6 | rebuild a missing table | refused | same message; exit 2 |
| T7 | verify with a recount whose keys are not unique | FAIL, non-unique keys reported | FAIL, non-unique keys 4 on both sides; exit 1 (the join of non-unique keys multiplies rows: 1,444,548 "differing"; the FAIL and the non-unique count are what matter) |
| T8 | missing recount file | refused before connecting | "--recount-sql: host file 'sql/recount/nope.sql' not found"; exit 2 |
| T9 | unknown schema | refused | "schema no_such_schema has no events table"; exit 2 |
| T10 | test_poller: one scoreboard row damaged (views +100), verify | FAIL, 1 row | FAIL, 1 row differs; exit 1 |
| T11 | rebuild with a recount that clashes on the primary key | error, whole transaction rolled back | UniqueViolation; exit 2; table fingerprint (count, sums, md5 of all rows) identical before and after |
| T12 | rebuild while another session holds a write lock on events (as a batch mid-commit would) for 45 s | gives up after lock_timeout 30 s, table unchanged | LockNotAvailable after 32 s; exit 2; fingerprint unchanged |
| T13 | rebuild the damaged table | refilled from events, verified, committed | 393 rows inserted, PASS, committed; reports "test_poller_v1: batches up to 0"; verify PASS afterwards |

Fingerprint of test_poller.scoreboard before T10 and after T13: `393|29899|4629|991|353b4fe9a19e5400c8d18432b705d4da` (identical: the repair restored the original exactly).

Not tested: rebuild while a real streaming job is running and committing batches (T12 shows the lock behaviour with a held lock; the runbook says to stop the job before a rebuild).
