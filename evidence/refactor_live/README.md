# Refactored job, run live and compared with the previous code (20 Dec 2026)

Commit 11c3160 split long functions and renamed variables across `jobs/` and moved the stage
column list into `jobs/kloudkart/columns.py`. This run checks that the streaming job still stores
exactly what the previous code (commit 9eb947e) stored.

1. The new `stream_events.py` ran live: `./scripts/start_job.sh verify_new verify_new_v1
   /opt/kloudkart/landing/verify_refactor`, while the generator wrote into that folder at
   today's volume: `./scripts/generate.sh --cohort cohort_1 --out
   /opt/kloudkart/landing/verify_refactor --rate 26 --minutes 5` (`generator.log`: 99 files,
   7,805 rows; start time in `gen_start.txt`). The job's log lines are in `job_new.log`.
   The last status check before stopping showed 99 of 99 files stored, worst wait 7.0 s.
2. `reconcile_new.txt`: R1 to R8 PASS, RECONCILED (59 batches, 7,652 events, 45 quarantined).
3. The previous commit's `jobs/` (from `git archive 9eb947e jobs`, copied to the container's
   `/tmp`) ran on the same 99 files into schema `verify_old`. It started after the generator
   finished, so it read everything in 1 batch (`job_old.log`). `reconcile_old.txt`: RECONCILED,
   same totals.
4. `compare_new_vs_old.txt`: `jobs/tests/compare_engines.py verify_new verify_new_v1 verify_old
   verify_old_v1`: batch_files, events, event_sources, quarantine and the scoreboard recount
   all have 0 differing rows (SAME ROWS).

`reconcile_new.stderr.log` and `reconcile_old.stderr.log`: Spark's stderr from the two reconciles
(`scripts/reconcile.sh` keeps it beside each output). Start-up INFO lines only, plus one WARN that
Spark prints for every glob path: it looks for a metadata folder named
`/opt/kloudkart/landing/verify_refactor/events_*.csv`, finds none ("FileNotFoundException") and
reads the files normally. No error affected either result.

Spark container 2 CPU / 4 GB, local[2], trigger 5 s. The generator's folder
`/opt/kloudkart/landing/verify_refactor` (landing volume) and the schemas `verify_new` and `verify_old` were left in place.
