# evidence/drill_db_outage/: the database stopped during a supervised run

`./scripts/drill_db_outage.sh 120`, 20 Dec 2026 15:39 to 15:48Z. Spark container 2 CPU / 4 GB,
local[2], trigger 5 s; generator in its own container at 26 ev/s (today's volume) for 8 minutes;
supervisor and alert at their chosen settings. Scratch schema `dbdown_20261220t153937z`, its own
folder in the landing volume. Nothing else was running (`timeline.txt`, line 3).

What was done: 90 s into the run, `./scripts/dc.sh stop db` stopped the PostgreSQL container (its
data volume stays). It was started again 120 s later and was healthy at 15:43:34Z.

| time (UTC) | what happened | file |
|---|---|---|
| 15:41:24 | database stopped | `timeline.txt` |
| after 15:41:21 | batch 15 (15:41:21) was the last one stored; the write of batch 16 failed, the query stopped and the job exited (the error lines carry no time; the supervisor found it gone at 15:41:41) | `job.log` lines 33-38 |
| 15:41:41, 15:42:31, 15:43:20 | the supervisor's restarts 1, 2 and 3 of 3. The first two failed before starting the job: `start_job.sh` could not reach the database to check the tables | `supervisor.log` |
| 15:42:24 | the alert sent FIRING (the check itself failed twice in a row: the database did not answer) | `alert.log` |
| 15:43:34 | database healthy again | `timeline.txt` |
| 15:43:35 | restart 3 started the job; it resumed from its checkpoint | `supervisor.log` |
| 15:43:52 | batch 16 ran again (rolled back by PostgreSQL when the database stopped) and was stored once; batch 17 caught up 49 files in 2.7 s | `job.log` lines 41-43 |
| 15:45:20 | the alert sent CLEARED, "after 3 min 30 s" | `alert.log` |
| 15:48:40 | every file stored; `# RECONCILED` | `reconcile.txt` |

Result, from the job's own clock (`latency.txt`): 158 files; landed to stored median 4.82 s, max
150.51 s; 41 files over 30 s, all of them landed while the database was down or just before.

What this shows:
- Nothing partial was stored: the batch in flight was rolled back and ran again once.
- Nobody had to act, because the database came back before the supervisor's third restart.
  Restart 3 came one second after the database was healthy. An outage a little longer, about
  2 minutes or more with the default settings (check every 10 s, back-off 10 s, 3 restarts in
  15 minutes), uses up the 3 restarts while the database is still down. The supervisor then
  gives up, the alert is already firing, and the on-call engineer starts it again
  (`./scripts/start_supervised.sh`, runbook section 11) once the database answers. That path was
  not needed here; the give-up itself was drilled in `evidence/supervisor_drill/`.
- The supervisor's log line for the two failed restarts said "exit 1 (4 = Spark container not
  running)", which was misleading: the cause was the database. `scripts/supervise.sh` now names
  the exit code it got (fixed after this drill).
- The alert's first check (15:39:50Z) found no folder yet, because the generator had not
  started. That counted as one bad check and did not fire.
