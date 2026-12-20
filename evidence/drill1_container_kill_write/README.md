# Container kill during a write (postmortem action 4), 2026-12-20, 01:26Z to 01:43Z

Spark container 2 CPU / 4 GB, local[2], trigger 5 s; generator at the normal pace for 15 min in
its own one-off container; schema `ckill`, stream `ckill_v1`, folder
`/opt/kloudkart/landing/ckill`; the job under the supervisor (runbook section 11, defaults), as
decided for the graded drill. Laptop on battery (charger not connected), keep-awake on, so the
cold-start times below are slower than on mains power (13 to 16 s here, 7.5 to 8.3 s in the
supervisor drill). Instructor tool: `scripts/drill_container_kill.sh` (host side: watches
`pg_stat_activity` for the job's write transaction, then `docker kill` of the Spark container).

| Attempt | What happened | Result |
|---|---|---|
| 1 (no lock) | the host-side kill landed 1.0 s after batch 30 committed (ledger and checkpoint): a normal-pace write is shorter than the host's reaction time | nothing in flight; container and job back 30 s after the kill; reconciled |
| 2 (instructor holds `LOCK TABLE ckill.events` for 15 s) | batch 59's transaction opened at 01:33:37.698Z and waited on the lock; container killed at 01:33:38.694Z with it open; ledger max 58 | the dead session stayed until the lock was released (01:33:48.03Z), then PostgreSQL logged "unexpected EOF on client connection with an open transaction" and rolled it back; nothing of batch 59 stored; supervisor had the job running 28 s after the kill; batch 59 ran again once at 01:34:43Z; alert fired 01:34:49Z, cleared 01:35:49Z; reconciled |

Also run: `stop_supervised.sh ckill_v1 --leave-job-running` (supervisor stopped, job kept
running and fresh).

Reconciled after attempt 2 (17,039 events = scoreboard, 477 purchases) and at the end: 300
files, 23,766 data lines, 23,251 events = scoreboard total, 659 purchases = scoreboard
purchases, 135 quarantined, all checks pass (`final_reconcile.txt`).

The lock in attempt 2 is the instructor's way to make the kill land inside the transaction; it
is not part of the pipeline. What it shows beyond the 19 Dec process kill: when the whole
container dies mid-transaction, the database ends the dead session and rolls back, and nothing
partial is stored; a session blocked on a lock lingers until the lock is released.

Commands (instructor side, from the repo root, with the job already running on `ckill`):

```
# attempt 1
./scripts/drill_container_kill.sh ckill ckill_v1 120 \
    > evidence/drill1_container_kill_write/instructor_container_kill.txt
# attempt 2: hold the lock in the background, then wait for the job's next write and kill
./scripts/psql.sh -v schema=ckill -v seconds=15 -f - < sql/drills/hold_events_lock.sql \
    > evidence/drill1_container_kill_write/instructor_lock.txt &
./scripts/drill_container_kill.sh ckill ckill_v1 60 \
    > evidence/drill1_container_kill_write/instructor_container_kill_2.txt
```

On the night, the lock's statements were typed into psql by hand. They were written down
afterwards, unchanged, as `sql/drills/hold_events_lock.sql` (20 Dec), so attempt 2 can be
repeated; `instructor_lock.txt` is the output of the hand-typed statements, and the committed
file prints the same three results (checked on a scratch schema, 20 Dec 16:05Z).

Files: `timeline.txt`, `instructor_container_kill.txt` (attempt 1),
`instructor_container_kill_2.txt` and `instructor_lock.txt` (attempt 2), `postgres_log.txt`,
`supervisor.log`, `alert.log`, `job.log`, `generator.log`, `final_reconcile.txt`.
