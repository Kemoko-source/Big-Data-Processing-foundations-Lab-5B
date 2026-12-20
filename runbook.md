# Runbook: Kloud Kart live shopper activity (Lab 05B)

> Written 17 Dec 2026, before the drills; updated 19 Dec after the drill 1 rehearsal and 20 Dec
> for the supervisor (section 11). Nothing in this file is a guess: every command below was run
> on 17, 19 or 20 Dec (sections 10 and 11).

For an on-call teammate who has never seen the code. Every command runs from the repo root in
Git Bash. Folders given to the scripts are paths **inside the Spark container**
(`/opt/kloudkart/...`).

**Where the files live.** `/opt/kloudkart/landing` (the feed) and `/opt/kloudkart/checkpoints`
are **Docker volumes** (`LANDING_DIR=spark_landing`, `CHECKPOINT_DIR=spark_checkpoints` in
`.env`), not folders you can open in Windows. On the Windows folder, Spark took seconds per
batch just to find new files (`evidence/listing/`, `evidence/live3/`). Look at them from inside
the container, for example `./scripts/dc.sh exec spark ls /opt/kloudkart/checkpoints`.

- **Never** run `./scripts/dc.sh down -v` or `docker volume rm`: it deletes the feed (evidence)
  and every checkpoint. `./scripts/dc.sh down` without `-v` keeps them.
- The repo's `landing/` (the earlier runs) is mounted read-only at `/opt/kloudkart/landing_host`.
- The feed is written by `./scripts/generate.sh` (the provided generator, unchanged, in its own
  one-off container), for example
  `./scripts/generate.sh --cohort cohort_1 --out /opt/kloudkart/landing/live`.

## 1. What runs, and where

- **Two containers**, started with `./scripts/dc.sh up -d`:
  - `kk05b-spark-1`: the streaming job runs here. Limits 2 CPU, 4 GB. Spark UI at
    http://localhost:4042 while a job runs.
  - `kloudkart_analytics`: PostgreSQL 16, the analytics database.
  - With the alert (section 4): `kk05b-mailpit-1` (the inbox, `--profile alerts`) and one
    `kk05b-alert-<stream>` container per watched stream.
- **One job per stream.** A stream is one watched folder, one PostgreSQL schema and one stream
  name. The stream name names the checkpoint folder (`/opt/kloudkart/checkpoints/<stream>/`) and the rows the
  job writes to `batch_ledger`.
- **The live stream:** folder `/opt/kloudkart/landing/live`, schema `shopper`, stream `live_v1`.
  These are the names for the drills. A new stream name (`live_v2`, then `live_v3`) is used
  only when section 7 says so.
- **What the job does:** it watches the folder and picks up each new `events_*.csv`, about every
  5 s. It cleans each batch of files and writes it to PostgreSQL **in one transaction**: the
  whole batch is stored or none of it is.
- **Tables** (all in the stream's schema):

  | Table | Holds |
  |---|---|
  | `events` | one row per shopper event |
  | `event_sources` | every file each event arrived in |
  | `quarantine` | every line the job could not use, with the reason |
  | `batch_files` | one row per file loaded, with its landing time |
  | `batch_ledger` | one row per committed batch |
  | `scoreboard` | views, cart adds and purchases per category per minute |

- **The feed is evidence.** Never edit, move, rename or delete anything in `/opt/kloudkart/landing` (or the repo's `landing/`). The job only
  reads it.
- **Logs:**
  - `logs/<stream>.log`: one line per batch, starting `# <UTC time> batch N:`.
  - Spark's own warnings, in the same file.

## 2. Start, stop and check

**Exit codes.** Every operating script uses the same numbers:

| Script | 0 | 1 | 2 | 3 | 4 | 5 |
|---|---|---|---|---|---|---|
| `start_job.sh` | started | failed (for example the tables could not be created: database down) | usage or bad schema name | already running: not started twice | Spark container not running | |
| `stop_job.sh` | stopped, or was not running | could not stop it | usage | | Spark container not running | |
| `job_status.sh` | running and FRESH | running but STALE | usage | process not running | Spark container not running | |
| `reconcile.sh` | `# RECONCILED` | a check failed | usage, bad schema name, or its output file already exists | | Spark container not running | |
| `start_supervised.sh` | started or adopted | a supervisor already runs, or the first start failed | usage | | Spark container not running | no host Python |
| `stop_supervised.sh` | stopped, or nothing was running | could not stop it | usage | | | |

`start_job.sh` returns 1, never 3, when the tables cannot be created: 3 means "already running",
and the supervisor would otherwise take it as a running job to adopt (fixed 20 Dec).

**Start:**

```bash
./scripts/start_job.sh shopper live_v1 /opt/kloudkart/landing/live
```

- For the live stream, start it with `./scripts/start_supervised.sh` instead (same arguments):
  it then restarts by itself after a crash (section 11).
- Returns at once; the job keeps running after the terminal closes.
- Refuses to start a second copy of the same stream.
- Creates any missing table first, which is safe to repeat.
- The job needs about 10 to 15 s to start, plus the time to list the folder: 2 to 8 s for 459
  files on 17 Dec (Spark container 2 CPU / 4 GB).

**Stop:**

```bash
./scripts/stop_job.sh live_v1
```

- Sends a normal stop, waits up to 60 s, then forces it.
- A batch being written when the job stops is rolled back by PostgreSQL, never half-stored
  (section 5).
- Safe to run when nothing is running.

**Check:**

```bash
./scripts/job_status.sh shopper live_v1 /opt/kloudkart/landing/live
```

It prints three things:
- `process=running` or `process=NOT_RUNNING`
- one freshness line: `state=FRESH`, `STALE` or `UNKNOWN`, with the numbers behind it
- the last batch lines of the log

Exit codes: 0 running and fresh, 1 stale, 2 the check itself failed, 3 not running, 4 the
Spark container itself is down (`container=DOWN`; start it with `./scripts/dc.sh up -d spark`).

| Field | Meaning |
|---|---|
| `pending` | files in the folder the job has not stored yet |
| `oldest_pending_wait_s` | how long the oldest of them has waited since it landed |
| `recent_worst_landed_to_commit_s` | slowest landing-to-stored time among files stored in the last 120 s |
| `since_last_commit_s` | seconds since the last batch was stored |
| `state=STALE` | either wait above is over 30 s (the freshness target) |

**Check the whole stream against the files on disk** (section 6):

```bash
./scripts/reconcile.sh shopper live_v1=/opt/kloudkart/landing/live
```

**Containers and database:**

```bash
./scripts/dc.sh ps                          # both containers Up, the database (healthy)
./scripts/psql.sh -c "SELECT 1"             # the database answers
```

## 3. Healthy, stuck or dead

| Sign | Healthy | Stuck | Dead |
|---|---|---|---|
| `job_status.sh` | `process=running`, `state=FRESH` | `process=running`, `state=STALE`, and `pending` or `oldest_pending_wait_s` keeps growing between two checks a minute apart | `process=NOT_RUNNING` (exit 3) |
| Log | a `batch N:` line every few seconds while files arrive | no new `batch` line for over 2 min while files arrive, or the same error repeating | last lines show an error, or a `refused:` line (section 7) |
| Database | `SELECT 1` answers | `SELECT 1` hangs or fails: the job cannot store anything | |

**Not a fault:**
- Right after a start or restart, the first batch reads every file not yet stored. It can stay
  `STALE` until that batch is stored and the 120 s window has passed.
- A test run over an old folder shows `STALE` because its files landed hours ago.

**If it is stuck:**
1. Read the last 50 lines of `logs/<stream>.log`.
2. Check the database answers (`SELECT 1`).
3. Stop the job, then start it again (section 2).
4. If it is still stuck after one restart, escalate (section 4).

**If it is dead:** follow section 5.

## 4. When the freshness alert fires

**The alert** (`jobs/ops/freshness_alert.py`):
- **Channel:** an email to the on-call inbox (Mailpit, `http://localhost:8025`; sender
  `freshness-alert@kloudkart.example`, recipient `oncall-data@kloudkart.example`).
- **Threshold:** 30 s from a file landing to its rows being stored (the brief's target).
- **Check:** every 30 s. A check is late when a file stored since the previous check took over
  30 s, a file still waiting has waited over 30 s, or the check itself failed.
- **Fires** after 2 late checks in a row (one email). **Reminds** every 30 min while still late.
  **Clears** after 2 on-time checks in a row (one email, with how long it lasted).
- **First responder:** the on-call data engineer. Escalation: the pipeline owner (section 9),
  when the job is still stale after one restart, or when any reconcile check fails.
- Why these settings: `latency_report.md`, section "Freshness alert".

Start, stop and check the alert (it runs in its own container, so it keeps watching when the
job's container stops):
- Start: `./scripts/start_alert.sh shopper live_v1 /opt/kloudkart/landing/live`
- Stop: `./scripts/stop_alert.sh live_v1`
- Is it running, and what did it see: `tail -5 logs/alert_live_v1.log` (one line per check).
  `SEND FAILED` there means the email did not go out (it retries every check): check that
  Mailpit is up with `./scripts/dc.sh --profile alerts ps mailpit`.

Start the alert whenever the job is started, and stop it after the job is stopped on purpose,
or it will (correctly) fire.

First steps for whoever receives it:

1. Run `./scripts/job_status.sh shopper live_v1 /opt/kloudkart/landing/live`.
2. If it shows `process=NOT_RUNNING`: the job is dead. Follow section 5.
3. If it shows `process=running` and `state=STALE`: compare `pending` with a check one minute
   later.
   - **Falling:** the job is catching up, for example after a restart or a burst of files.
     Keep watching until `state=FRESH`.
   - **Not falling:** the job is stuck. Follow section 3.
4. If it shows `state=UNKNOWN`: the check itself failed, usually because the database is down.
   Check the containers and the database (section 2). Once the database answers, check
   `logs/supervisor_<stream>.log`: if the last line is `GIVE_UP`, start the job again with
   `./scripts/start_supervised.sh` (section 11). In the 20 Dec drill a 120 s outage ended just
   before the supervisor's last restart, so nobody had to act
   (`evidence/drill_db_outage/README.md`).
5. If it shows `state=FRESH`: the alert has cleared.
6. Tell Nana's analyst (who queries the scoreboard) when the numbers were not fresh, and for
   how long: the `[CLEARED]` email gives the window. `recent_worst_landed_to_commit_s` and the log's batch lines give the times.

## 5. The job died mid-batch (drill 1)

**What a stopped job leaves behind:**
- The job stores a batch in **one PostgreSQL transaction**. If the job dies before that
  transaction commits, PostgreSQL rolls it back. No events, scoreboard counts or ledger row of
  that batch are left.
- Spark writes `<checkpoint>/offsets/N` when it **plans** batch N (which files) and
  `<checkpoint>/commits/N` when the batch is **finished** (`<checkpoint>` =
  `/opt/kloudkart/checkpoints/<stream>`, inside the container).
- On restart, Spark runs again any planned batch that has no `commits/N`, **with the same
  files**.
- The job first checks `batch_ledger`. If batch N is already there (the job died after the
  database commit but before Spark wrote `commits/N`), it logs
  `batch N: already in batch_ledger, skipped`.
- Even without that check, every insert ignores rows already stored. A re-run batch cannot add
  an event or a scoreboard count twice.

**The alert during this:** it fires about 60 to 80 s after the job dies (measured in the
19 Dec rehearsal) and clears by itself about 2 min after the restart. That is expected; carry on
with the steps.

**Steps:**

1. **Confirm it is dead:** `./scripts/job_status.sh shopper live_v1 /opt/kloudkart/landing/live`
   shows `process=NOT_RUNNING`. Note the time (UTC).
   - If it shows `container=DOWN` (exit 4), the whole Spark container was killed. Start it:
     `./scripts/dc.sh up -d spark` (about 2 s; the checkpoints and the feed are on volumes and
     survive), then run step 1 again. It now shows `process=NOT_RUNNING`.
2. **Find what was in flight.** Do not change anything in the checkpoint.

   ```bash
   ./scripts/dc.sh exec spark sh -c 'cd /opt/kloudkart/checkpoints/live_v1 && echo "offsets max: $(ls offsets | sort -n | tail -1)  commits max: $(ls commits | sort -n | tail -1)"'   # planned vs finished
   ./scripts/psql.sh -c "SELECT max(batch_id), max(committed_at) FROM shopper.batch_ledger WHERE stream_name = 'live_v1'"
   tail -5 logs/live_v1.log
   ```

   - Highest `offsets` number = highest `commits` number: no batch was in flight.
   - `offsets` has N and `commits` does not, and the ledger's max is N − 1: batch N was being
     written and was rolled back. Its files are listed in `/opt/kloudkart/checkpoints/live_v1/sources/0/`, on
     the lines with `"batchId":N`:
     `./scripts/dc.sh exec spark sh -c 'grep -h "\"batchId\":N" /opt/kloudkart/checkpoints/live_v1/sources/0/*'`
     (put the number for N). For the post-mortem, prove none of a file was stored:
     `./scripts/psql.sh -c "SELECT (SELECT count(*) FROM shopper.batch_files WHERE file_name = '<file>') AS files, (SELECT count(*) FROM shopper.event_sources WHERE file_name = '<file>') AS sources, (SELECT count(*) FROM shopper.quarantine WHERE file_name = '<file>') AS quarantined"`
     (all 0). After the restart, the log's `batch N:` line shows the same file stored once.
   - `offsets` has N, `commits` does not, and the ledger's max is N: batch N reached the
     database. Spark will skip it on restart.
3. **Restart under the same stream name:**
   `./scripts/start_job.sh shopper live_v1 /opt/kloudkart/landing/live`.
4. **Watch it catch up:** run `job_status.sh` every minute until `state=FRESH`. The log shows
   batch N run again (or skipped), then new batches.
5. **Prove nothing was lost or counted twice:**
   `./scripts/reconcile.sh shopper live_v1=/opt/kloudkart/landing/live --grace 30`. Every
   check must PASS and the last line must be `# RECONCILED`. The output is saved in
   `evidence/reconcile/`. `--grace 30` reports files that landed in the last 30 s as pending,
   not missing, because the job is running. It takes about a minute. R1b's note "N landed after
   the folder was listed" is normal while the job runs (files stored after the check started).
6. Keep `logs/live_v1.log`, the reconcile output and the step 2 output for the post-mortem.

## 6. What `reconcile.sh` proves

It reads the files on disk and the tables. It changes nothing.

| Check | Must be 0 |
|---|---|
| R1 | files on disk never stored, or stored files gone from disk |
| R2 | stored files whose line count or landing time differs from disk now (a file read while it was still being written) |
| R3 | per file: data lines ≠ event copies + quarantined lines |
| R4, R5 | the ledger's totals differ from `batch_files` and the tables |
| R6 | missing batch numbers |
| R7 | events without the source row of the file they first arrived in |
| R8 | scoreboard cells that differ from a recount of `events` |

**If a check fails:**
- Do not restart or delete anything. Save the output.
- **R2 failing:** a file was read half-written. Escalate to the pipeline owner, then re-read
  under a new stream name (section 7): the key makes a re-read safe (ADR-002) and no table is
  edited by hand. Reconcile the new name afterwards. The re-read under a new stream name was
  rehearsed on 17 Dec: 459 files re-read, 0 new events, no scoreboard change, reconcile passed
  (`evidence/reconcile/test_ops_20261217T135949Z.txt`, ADR-001). That re-read did not include a
  half-written file: check R2 has never failed (it passed in all 43 saved reconciles that
  include it, `evidence/reconcile/`).
- Any other check failing: escalate.

## 7. Deleting a checkpoint

**Facts:**
- The checkpoint records which files the stream has read. It is the job's own folder, not
  evidence.
- Without it, the job reads every file in the folder again.
- Re-reading is safe for the numbers. Measured on 17 Dec, 2 CPU / 4 GB: re-reading 459 files
  under a new stream name stored 0 new events, 0 new sources and 0 scoreboard changes, and
  reconciled.
- Re-reading costs time, and the job is `STALE` until it catches up: 45 s from the start
  command to the batch being stored, 17.9 s of it the batch itself.
- The job **refuses to start** if the checkpoint is missing but `batch_ledger` already has rows
  for that stream name. It logs `refused: ... Start under a new stream name`. Batch numbers
  restart at 0 with a new checkpoint, so reusing the name would make the job skip new files as
  "already stored".

**Never:**
- delete a checkpoint while its job is running
- delete a checkpoint and restart under the same stream name (the job refuses)
- delete or edit single files inside a checkpoint

**When it is safe** (corrupt checkpoint, or a change it cannot absorb):

1. Stop the job: `./scripts/stop_job.sh live_v1`.
2. Move the checkpoint aside; do not delete it yet:
   `./scripts/dc.sh exec spark mv /opt/kloudkart/checkpoints/live_v1 /opt/kloudkart/checkpoints/retired_live_v1_$(date -u +%Y%m%dT%H%M%SZ)`.
3. Start under the next stream name:
   `./scripts/start_job.sh shopper live_v2 /opt/kloudkart/landing/live`.
4. When it is `FRESH`, reconcile both names:
   `./scripts/reconcile.sh shopper live_v1=/opt/kloudkart/landing/live live_v2=/opt/kloudkart/landing/live --grace 30`.
5. Delete the retired folder only after step 4 shows `# RECONCILED`, and the post-mortem has
   what it needs from it.

## 8. A change the checkpoint cannot absorb (drill 2)

Facts about this design:
- The scoreboard is a **PostgreSQL table**, not Spark state. The checkpoint holds only which
  files were read (`state/` does not exist in it).
- The scoreboard can be rebuilt at any time from `events`, which hold every stored event once.
  Check R8 compares the two.
- Two ways to ship the change:
  - keep the checkpoint and stream name, and change only the table and the code that fills it
  - or move to a new stream name (section 7)

**Default: keep the checkpoint and the stream name.** The checkpoint holds only which files
were read, which the change does not touch, so keeping it avoids re-reading the day's files and
keeps one ledger for the day. Use a new stream name (section 7) only if the job refuses to start
from the existing checkpoint. The choice made on the day, and why, goes in an ADR for the drill.
The exact change is given on the day.

Steps common to both:

1. Stop the job (`stop_job.sh`). Record the cut-over point (last batch, time, event and
   scoreboard totals, in one snapshot; saved under `evidence/drill2/`):
   `./scripts/scoreboard_switch.sh cutover --schema shopper --stream live_v1`.
2. Add the new table in a new numbered file in `sql/`, so it is created by committed SQL. Apply
   it with `./scripts/apply_sql.sh shopper`.
3. Write the new aggregation as a recount over `events` in `sql/recount/<new table>.sql` (rules in
   `sql/recount/scoreboard_minute.sql`), then rebuild the new table from `events` in one
   transaction while the job is stopped. Then the history for the day so far comes from the raw
   events, not from re-reading files:
   `./scripts/scoreboard_switch.sh rebuild --schema shopper --table <new table> --recount-sql sql/recount/<new table>.sql`.
   It commits only if the table then equals the recount; on any error it rolls back and the
   table is as it was. If the job is still writing, it gives up after 30 s (lock timeout).
4. Change the job's code, then start it (section 2 or section 7).
5. Prove the switch-over counted nothing twice and skipped nothing:
   - the reconcile passes
   - the new table equals a recount from `events`, both at the cut-over and after new batches:
     `./scripts/scoreboard_switch.sh verify --schema shopper --table <new table> --recount-sql sql/recount/<new table>.sql`
     (`PASS`, exit 0; the old scoreboard is checked the same way with
     `sql/recount/scoreboard_minute.sql`)
   - the events stored after the cut-over raised the new table by exactly their own counts

## 9. Who owns what

- Pipeline owner: Kemoko.
- First responder to the alert: the on-call data engineer. Their back-up: the pipeline owner.
- Who tells Nana's analyst when numbers were stale or wrong: the first responder, by email, with
  the window from the `[CLEARED]` email (section 4, step 6).

## 10. How this runbook was tested (17, 19 and 20 Dec 2026)

Tests used a throwaway schema `test_ops`, the frozen dev feed (`landing/`, 459 files), and Spark
at 2 CPU / 4 GB, `local[2]`. Evidence is in `evidence/runbook_test/test_ops.log` and
`evidence/reconcile/test_ops_20261217T135949Z.txt`.

| Step | Result |
|---|---|
| `start_job.sh` | started; a second start of the same stream was refused |
| `stop_job.sh` | stopped twice while batch 0 was being written; no ledger row; `offsets/0` without `commits/0` |
| Restart | batch 0 ran again and was stored once |
| Restart with nothing new | no new batch |
| `job_status.sh` | exit 1 (stale) while running over the old folder, exit 3 when stopped |
| Checkpoint deleted, restart under the same name | refused |
| Restart as `test_ops_v2` | re-read every file, stored nothing new |
| `reconcile.sh` over both names | `# RECONCILED` |

**Drill 1 rehearsal, 19 Dec** (`evidence/drill1_rehearsal/`): a live feed at the normal pace,
stream `rehearsal_v1`, the alert running; section 5 followed step by step.

| Kill | Result |
|---|---|
| `kill -9` of the job's processes during batch 21's COPY (`jobs/ops/drill_kill.py`) | batch 21 offset written, not committed; nothing of it stored; it ran again once on restart; alert fired 60 s after the kill and cleared; `# RECONCILED` |
| `docker kill` of the whole Spark container (landed 2 s after batch 87 finished: nothing in flight) | `job_status.sh` said `container=DOWN`; `dc.sh up -d spark`, then the steps; alert fired 78 s after the kill from its own container; `# RECONCILED` |

What the rehearsal changed:
- step 2 shows the highest batch numbers (`ls` sorted them as text: 10 before 2)
- step 1 covers a killed container. Before the fix, with the Spark container down,
  `dc.sh exec spark` silently ran in the alert's container: `job_status.sh` reported from there
  and `start_job.sh` printed "started" without starting anything. `dc.sh`, `job_status.sh` and
  `start_job.sh` now refuse and say to start the container.
- `reconcile.sh` R1b no longer fails on files stored while it runs (7 such files in the first try)

Tested 20 Dec (`evidence/drill1_container_kill_write/`, Spark 2 CPU / 4 GB, under the supervisor):
- a container kill **during** a write: batch 59's transaction was open when the container died;
  PostgreSQL rolled it back when the dead session ended, nothing of it was stored, it ran again
  once after the restart; `# RECONCILED`. If the dead job's session is waiting on a lock, it
  lingers (`job sessions left: 1`) until the lock is released, then ends and rolls back.
- `stop_supervised.sh <stream> --leave-job-running`: the supervisor stopped, the job kept running.

Scope: this is a one-person team, so every rehearsal above was done by the runbook's author.
Nobody else has followed it cold. The first on-call engineer who is not the author should do
one rehearsal (section 10) with the author watching, before their first shift alone.

## 11. Automatic restart (supervisor)

> Added 20 Dec 2026. Its rules are unit-tested (`jobs/tests/test_supervisor_rules.py`, run by
> `./scripts/run_tests.sh`), and it
> was drilled on the real stack on 20 Dec, 00:32 to 01:14Z (`evidence/supervisor_drill/`): a
> process kill during a write, a container kill, both kinds of stop asked for, a killed
> supervisor and a crash loop; reconciled after each kill and at the end. Why it exists:
> `decisions/ADR-006-automatic-restart.md`.

**What it does.** A supervisor runs on the host for one stream, like `start_job.sh`. It starts
the job (or adopts it if it is already running), then checks every 10 s that the job's process
is in the Spark container. When the job is gone:
- nobody asked to stop it: after a 10 s back-off it restarts it under the **same stream name**,
  so it resumes from its checkpoint (a batch that was in flight runs again and is stored once,
  section 5)
- the Spark container is stopped (killed): it runs `./scripts/dc.sh up -d spark`, waits up to
  90 s for it to run, then restarts the job
- after 3 restarts within 15 min it **gives up**: the job stays down and the freshness alert
  fires (section 4)

Every decision is one line in `logs/supervisor_<stream>.log`, with the UTC time and the reason.
The rules are in `jobs/ops/supervisor_rules.py`; the loop is `scripts/supervise.sh`. It needs
Python 3.10 or later on the host (`python3`, `python` or `py`). The alert is separate and is
started as before (section 4).

**Commands:**

```bash
./scripts/start_supervised.sh shopper live_v1 /opt/kloudkart/landing/live   # instead of start_job.sh
./scripts/stop_supervised.sh live_v1                       # stop the job on purpose, and the supervisor
./scripts/stop_supervised.sh live_v1 --leave-job-running   # stop only the supervisor
tail -5 logs/supervisor_live_v1.log                        # what it decided, and why
./scripts/run_tests.sh                                    # includes the rules' tests (fake clock)
```

- `start_supervised.sh` takes the same arguments as `start_job.sh` and returns once the job has
  started. It refuses a second supervisor for the same stream. Exit codes: 0 started or adopted,
  1 a supervisor is already running or the first start failed, 2 usage, 4 the Spark container is
  not running (start it first), 5 no Python 3 on the host.
- `stop_supervised.sh` exit codes: 0 stopped (or nothing was running), 1 could not stop, 2 usage.

**Defaults** (environment variables, set before `start_supervised.sh`):

| Setting | Default | Variable |
|---|---|---|
| check interval | 10 s, plus a second look 3 s later before acting | `SUP_POLL_S` |
| back-off before a restart | 10 s | `SUP_BACKOFF_S` |
| give up after | 3 restarts within 15 min | `SUP_MAX_RESTARTS`, `SUP_WINDOW_S` (900) |
| wait after a start before the next check | 20 s | `SUP_START_GRACE_S` |
| wait for the container after `dc.sh up -d spark` | 90 s | `SUP_CONTAINER_WAIT_S` |
| a stop asked for but the job still running after | 75 s: the supervisor stops it too | `SUP_STOP_ENFORCE_S` |

**Decision (owner, 20 Dec): keep these defaults.** Why, from the drill (Spark container 2 CPU /
4 GB, `evidence/supervisor_drill/`):
- *Check every 10 s, look again 3 s later:* the supervisor acted 11.2 s after the process kill
  and about 8 s after the container kill. Most of the roughly 25 s recovery is the back-off and
  the job's own start, so checking more often would save little; the second look keeps a
  single failed `docker exec` from looking like a crash.
- *Back-off 10 s:* gives the killed job's processes and database session time to go (none were
  left 2 s after the kill) and slows a crash loop. It costs 10 s of each recovery.
- *Give up after 3 restarts in 15 min:* a restart cannot lose or double-count anything (six
  restarts in the drill, every reconcile passed), so the limit is about attention, not about
  the numbers. A fault that keeps coming back (database down, a refused checkpoint) is not
  fixed by restarting, and restarting forever would hide it. In the crash loop the supervisor
  gave up 3 min after the first kill and left the job down, so the alert brought a person.
- *20 s after a start:* the job needs 10 to 15 s to start, plus the folder listing (section 2);
  a check sooner would see a job that is still starting.
- *90 s for the container:* it was running 13 s after `dc.sh up -d spark` in the drill; 90 s
  leaves room on a slow host without waiting forever.
- *75 s to enforce a stop:* `stop_job.sh` waits up to 60 s before it forces a stop; 75 s covers
  that with a margin.

Revisit them if a real crash takes longer than about a minute to recover, or if the supervisor
gives up on a fault that one more restart would have fixed.

**A stop you asked for versus a crash.**
- `stop_job.sh` and `stop_supervised.sh` first write `logs/stop_requested_<stream>` (the UTC
  time), then stop the job. When the supervisor finds the job gone and that file is newer than
  the supervisor's start, it logs `STOP` and exits. It never restarts it.
- No such file, or an older one: the stop was not asked for. It logs `RESTART` (container up)
  or `CONTAINER_UP` (container stopped).
- The Spark container no longer exists (`./scripts/dc.sh down`): it logs `STAND_DOWN` and exits;
  it does not bring the stack back.
- `./scripts/dc.sh stop spark` or `docker kill` leaves the container stopped, which looks like a
  crash: the supervisor brings it back. **Stop the supervisor first**
  (`stop_supervised.sh`) before stopping containers on purpose.
- Docker does not answer: it logs `WAIT`, changes nothing and looks again.
- Both cases were drilled on 20 Dec with the real `supervise.sh` and a stand-in for the `docker`
  command (Docker Desktop was not stopped, because that would stop every container on the
  machine). Docker not answering gave two `WAIT` lines and no restart. Docker answering with
  the container gone gave `STAND_DOWN`, and the supervisor exited by itself.
  Command: `./scripts/drill_supervisor_docker.sh`. Evidence: `evidence/supervisor_drill/docker/`.

**Log lines:** `SUPERVISING` (started), `STARTED`, `ADOPT` (already running; not started
twice), `RESTART`, `CONTAINER_UP`, `CONTAINER_RUNNING`, `START_FAILED`, `CONTAINER_UP_FAILED`,
`STOP`, `STAND_DOWN`, `GIVE_UP` (with a `DETAIL` line: the job log's last line), `WAIT`,
`SUPERVISOR_STOPPED`, `TAKEOVER`, `REFUSED`. Lines starting `    |` are the output of the
scripts it ran.

**Graded drill 1: run it with the supervisor (owner's decision, 20 Dec).** It is how the system
would run for Nana, and the manual path is already rehearsed (`postmortem.md`). Tell the
instructor beforehand that the job restarts itself within about 25 to 30 s, so the drill shows steps
2, 4 and 5: what was in flight, the catch-up, and the reconcile. If the instructor wants to see
the manual restart, run `./scripts/stop_supervised.sh live_v1 --leave-job-running` first and
follow section 5 as rehearsed.

**Drill 1 with the supervisor running.** It restarts the job itself, usually before anyone
looks, so section 5 step 3 is done for you: the `RESTART` or `CONTAINER_UP` line and the next
`STARTED` line give the times. Section 5 steps 2, 4 and 5 still apply. By then the job may have
already run the in-flight batch again: the log's `batch N:` line shows it.

**When it gives up** (`GIVE_UP` in the log; the alert fires):
1. Read the `GIVE_UP` and `DETAIL` lines, and the last 50 lines of `logs/<stream>.log`.
2. Find why it keeps stopping before starting it again: a `refused:` line means section 7; the
   database not answering means section 2 (containers and database).
3. Follow section 5 from step 1. When the cause is fixed, start it again with
   `start_supervised.sh` (a new supervisor starts with no restarts counted).
4. Escalate as in section 4 if it still stops.

**Decision (owner, 20 Dec): one restart without a cause, then the cause first.** After a first
`GIVE_UP`, the on-call may run `start_supervised.sh` straight away, once they have saved the
`GIVE_UP` and `DETAIL` lines and the job log (step 1): a restart is safe for the numbers, and
stale numbers are what Nana notices. In the drill's crash loop the alert cleared 1 min 44 s
after that restart (its late window was 4 min 30 s in all). If it gives up a **second** time,
do not start it again: find the cause (step 2) and escalate (section 4).

**If the supervisor itself is killed:** the job keeps running, without a supervisor.
`start_supervised.sh` again takes over its lock (`TAKEOVER`) and adopts the running job
(`ADOPT`). After a host restart nothing is supervised: start the containers, then
`start_supervised.sh`.
