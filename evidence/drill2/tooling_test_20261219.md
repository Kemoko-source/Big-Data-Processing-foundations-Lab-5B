# Drill 2 tooling test, 2026-12-19 18:38-18:41Z

Tooling: `scripts/scoreboard_switch.sh` -> `jobs/ops/scoreboard_switch.py`, recount `sql/recount/scoreboard_minute.sql`.
No job running (checked in the Spark container first). Read-only tests on `live4` (run 4, stopped);
tests that write ran only on `test_poller` (the poller's dev-feed comparison schema, scratch).
Each run's own output is the `evidence/drill2/<subcommand>_<schema>_<UTC>.txt` file of the same minute
(index below). The recount is `sql/recount/scoreboard_minute.sql` except in T3, T7 and T11, which use a
deliberately wrong recount. On 19 Dec those three ran from a scratch copy outside the repo (the temp path
in their files' first line). They are now committed in `evidence/drill2/fixtures/`, so the tests can be
re-run.
Machine: Spark container 2 CPU / 4 GB, PostgreSQL 16 container (no limit); timings are not the point here.

| # | test | expected | result |
|---|---|---|---|
| T1 | cutover, live4 / live4_v1 | JSON of the cut-over point | batch 239 (240 batches), 30,998 events (26,072 view, 4,058 cart_add, 868 purchase); scoreboard 293 rows, same totals; exit 0 |
| T2 | verify live4 scoreboard vs recount | PASS | PASS, 0 rows differ; 293 rows each side; exit 0 |
| T3 | verify with a recount deliberately +1 view in the last minute (`fixtures/recount_off_by_one.sql`) | FAIL naming those rows | FAIL, 4 rows differ: the 4 categories of minute 16:36, each views +1; exit 1 |
| T4 | rebuild --table events | refused | "refusing to rebuild events: it is one of the job's own tables"; exit 2 |
| T5 | verify a missing table | refused | "table live4.no_such_table does not exist; create it with a numbered sql/NN_*.sql file ..."; exit 2 |
| T6 | rebuild a missing table | refused | same message; exit 2 |
| T7 | verify with a recount whose keys are not unique (`fixtures/recount_dupkeys.sql`, `--keys category`) | FAIL, non-unique keys reported | FAIL, non-unique keys 4 on both sides; exit 1. The tool still joined on the repeated keys and printed a meaningless 1,444,548 "differing" rows; fixed 20 Dec, see T7b |
| T8 | missing recount file | refused before connecting | "--recount-sql: host file 'sql/recount/nope.sql' not found"; exit 2 |
| T9 | unknown schema | refused | "schema no_such_schema has no events table"; exit 2 |
| T10 | test_poller: one scoreboard row damaged (views +100), verify | FAIL, 1 row | FAIL, 1 row differs; exit 1 |
| T11 | rebuild with a recount that clashes on the primary key (`fixtures/recount_pk_clash.sql`) | error, whole transaction rolled back | UniqueViolation; exit 2; table fingerprint (count, sums, md5 of all rows) identical before and after |
| T12 | rebuild while another session holds a write lock on events (as a batch mid-commit would) for 45 s | gives up after lock_timeout 30 s, table unchanged | LockNotAvailable after 32 s; exit 2; fingerprint unchanged |
| T13 | rebuild the damaged table | refilled from events, verified, committed | 393 rows inserted, PASS, committed; reports "test_poller_v1: batches up to 0"; verify PASS afterwards |

Fingerprint of test_poller.scoreboard before T10 and after T13: `393|29899|4629|991|353b4fe9a19e5400c8d18432b705d4da` (identical: the repair restored the original exactly).

## Added 20 Dec 2026: two guards, tested

No job running (checked in the Spark container first); Spark container 2 CPU / 4 GB.

| # | test | expected | result | file |
|---|---|---|---|---|
| T7b | T7 again after the fix: verify stops at the key check | FAIL naming the repeated keys, no row comparison | "FAIL key (category) not unique: repeated in the recount 4, in scoreboard 4; rows not compared"; exit 1 | `verify_live4_20261220T114455Z.txt` |
| T14 | rebuild while a job process runs in the Spark container (a stand-in process whose command line ends in `stream_events.py`) | refused before any lock | "refusing to rebuild while a stream is active ... 14460: python3 ... /tmp/drill_fake/stream_events.py"; exit 2 | `rebuild_test_poller_20261220T114439Z.txt` |
| T15 | rebuild when a batch was committed to the schema 2 s earlier (a ledger row inserted into the scratch schema `test_unit`, then deleted) | refused: a job running elsewhere | "refusing to rebuild while a stream is active ... guard_drill_v1 committed a batch at 2026-12-20T11:44:41Z"; exit 2 | `rebuild_test_unit_20261220T114442Z.txt` |
| T16 | rebuild with nothing active (T13 again) | the guard lets it through; committed and verified | 393 rows, PASS, committed; verify PASS | `rebuild_test_poller_20261220T114444Z.txt`, `verify_test_poller_20261220T114445Z.txt` |

The guard (`jobs/ops/scoreboard_switch.py`, `rebuild`) refuses while a `stream_events.py` or `poller.py`
process runs in the Spark container, or while any stream committed a batch to the schema in the last 60 s.
A rebuild during a running job is therefore refused, not left untested. If the guard were bypassed, the
lock in T12 is still there.

## Index of the files in this folder

| file | test |
|---|---|
| `cutover_live4_20261219T183837Z.txt` | T1 |
| `verify_live4_20261219T183839Z.txt` | T2 (PASS) |
| `verify_live4_20261219T183852Z.txt` | T3 (deliberate FAIL, 4 rows) |
| `rebuild_live4_20261219T183853Z.txt` | T4 |
| `verify_live4_20261219T183854Z.txt` | T5 |
| `rebuild_live4_20261219T183856Z.txt` | T6 |
| `verify_live4_20261219T183857Z.txt` | T7 (before the fix) |
| T8 has no file | refused by `scoreboard_switch.sh` before its output file is opened |
| `verify_no_such_schema_20261219T183859Z.txt` | T9 |
| `verify_test_poller_20261219T183923Z.txt` | before T10: the undamaged table, PASS |
| `verify_test_poller_20261219T183924Z.txt` | **T10, the deliberate failure**: one row damaged (views +100), FAIL, 1 row |
| `rebuild_test_poller_20261219T183926Z.txt` | T11 |
| `rebuild_test_poller_20261219T183931Z.txt` | T12 |
| `rebuild_test_poller_20261219T184050Z.txt` | T13 (rebuild) |
| `verify_test_poller_20261219T184051Z.txt` | T13 (verify afterwards, PASS) |
| 20 Dec files | T7b, T14, T15, T16 (table above) |
