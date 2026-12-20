# Post-mortem: drill 1, the job killed mid-batch (rehearsal, 19 Dec 2026)

Blameless: this describes what the system allowed to happen, not who did what.

**Scope.** This covers the drill 1 **rehearsal** of 19 Dec 2026, run on a live feed by the
pipeline owner, who played both the instructor (killing the job with `jobs/ops/drill_kill.py`)
and the on-call engineer (following `runbook.md` section 5). The instructor's own drill had not
happened when this was written; its timeline replaces this one when it does. Because the
on-call role knew when the kill would come, the human reaction times below are not realistic;
the system's own detection times (the alert) are.

**Machine.** Spark container 2 CPU / 4 GB, `local[2]`, trigger 5 s; PostgreSQL 16 container (no
limit); freshness alert in its own container; generator in its own container at the normal pace
(25 minutes); stream `rehearsal_v1`, schema `rehearsal`. Evidence: `evidence/drill1_rehearsal/`.

## Summary

The job was killed twice. First its processes were killed (`kill -9`) while batch 21 was being
written, and PostgreSQL rolled that batch back. Then the whole Spark container was killed, 2 s
after batch 87 had finished, so nothing was in flight. Both times the job was restarted with
the runbook, the alert fired and cleared by itself, and the reconcile proved that nothing was
lost or counted twice. Nana's numbers were never wrong; they were behind for about one minute
after the first kill and a little over two minutes after the second. The second kill showed
a fault in our tooling: with the Spark container down, the status check reported the numbers
as fresh and gave no sign the container was down.

## Impact on Nana's numbers

| | Kill 1 (process) | Kill 2 (whole container) |
|---|---|---|
| Last batch stored before the kill | batch 20, 22:30:32Z | batch 87, 22:37:16Z |
| Scoreboard behind until | 22:31:37Z (batch 22 stored the backlog) | about 22:39:36Z (backlog stored after the restart) |
| Longest wait of a file, landing to stored | 61.3 s | 136.9 s |
| Alert's late window (first late check to clear) | 2 min 00 s | 2 min 30 s |
| Wrong counts, at any moment | none | none |
| Events lost or counted twice | none (reconciled) | none (reconciled) |

While behind, the scoreboard was missing the most recent activity; it never showed a wrong
count, because a batch is stored in one transaction or not at all (ADR-001).

## Timeline (UTC, 19 Dec 2026)

| Time | Event | Source |
|---|---|---|
| 22:28:21 | generator started (normal pace) | `timeline.txt` |
| 22:28:33 | job started; 22:28:37 alert started | `timeline.txt` |
| 22:30:32.0 | batch 20 stored (ledger) | `instructor_kill.txt` |
| 22:30:36.0 | batch 21 starts its write transaction (`COPY` into the stage table) | `instructor_kill.txt` |
| **22:30:36.1** | **kill 1:** both job processes killed (SIGKILL) during batch 21's `COPY`; 2 s later the ledger's last batch is 20, no job session or process left | `instructor_kill.txt` |
| 22:30:44 | on-call step 1: `job_status.sh` says `process=NOT_RUNNING` (exit 3) | `step_outputs.txt` |
| 22:30:47 | step 2: `offsets/21` exists, `commits/21` does not, ledger max 20: batch 21 was in flight; its one file is `events_000045_20261219T223032.csv` | `step_outputs.txt` |
| 22:31:02 | check: nothing of that file in `batch_files`, `event_sources`, `quarantine` or the ledger | `step_outputs.txt` |
| 22:31:03 | step 3: job restarted under the same stream name | `step_outputs.txt` |
| 22:31:32 | batch 21 stored again, with the same file: 43 events, stored once (took 9.48 s: cold start) | `step_outputs.txt` |
| **22:31:36** | **alert `[FIRING]`**, 60 s after the kill (second late check in a row) | `alert.log` |
| 22:31:37 | batch 22 stores the 19 files that landed meanwhile | `step_outputs.txt` |
| 22:33:06 | alert `[CLEARED]` after 2 min 00 s | `alert.log` |
| 22:34:08 | step 4: `state=FRESH` (the status check's 120 s window has passed) | `step_outputs.txt` |
| 22:34:09 | step 5: reconcile: one check, R1b, fails on 7 files (see contributing factors) | `step_outputs.txt` |
| 22:36:40 | reconcile re-run with R1b fixed: every check PASS, `# RECONCILED` (12,595 events, scoreboard 12,595; 366 purchases) | `step_outputs.txt` |
| 22:37:16.7 | batch 87 stored | `step_outputs_container_kill.txt` |
| **22:37:18.7** | **kill 2:** Spark container killed (`docker kill`); ledger max 87, nothing in flight | `instructor_container_kill.txt` |
| 22:37:31 | step 1: `job_status.sh` reports `state=FRESH`, wrongly: with the Spark container down it ran inside the alert's container | `step_outputs_container_kill.txt` |
| 22:38:20–22:38:41 | `dc.sh` and `job_status.sh` fixed to refuse when Spark is down (`start_job.sh`'s check came after the rehearsal); container started | `step_outputs_container_kill.txt` |
| **22:38:36** | **alert `[FIRING]`**, 78 s after the kill, from its own container | `alert.log` |
| 22:38:46 | step 1 again: `state=STALE`, 31 files waiting, oldest 91.2 s | `step_outputs_container_kill.txt` |
| 22:38:57 | step 3: job restarted | `step_outputs_container_kill.txt` |
| 22:40:36 | alert `[CLEARED]` after 2 min 30 s | `alert.log` |
| 22:42:17 | step 4: `state=FRESH`; step 5 reconcile `# RECONCILED` (23,006 events, scoreboard 23,006; 654 purchases) | `step_outputs_container_kill.txt` |
| 22:53:28 | generator finished; 22:53:58 job and alert stopped | `timeline.txt` |
| 22:54:37 | final reconcile, job stopped: 499 files, 38,761 events, scoreboard 38,761, 1,109 purchases, 222 quarantined lines; every check PASS, `# RECONCILED` | `final_reconcile.txt` |

## Detection

- **By the system:** the freshness alert emailed the on-call inbox 60 s after kill 1 and 78 s
  after kill 2. That is the design: checks every 30 s, firing after 2 late checks in a row
  (`latency_report.md`, "Freshness alert"). It cleared by itself both times.
- **By a person:** the on-call role acted 8 s after kill 1, but only because it was waiting for
  the kill; in a real incident a person learns of it from the alert, so detection takes about
  1 to 1.5 minutes.
- **What misled:** after kill 2 the status check said `FRESH` for a job whose container was
  down. The alert, which reads the database and the folder from its own container, was right.

## What was in flight, and what happened to it

Kill 1 came during batch 21's write: one file, `events_000045_20261219T223032.csv`, 43 data
lines, being copied into the transaction's stage table. The transaction never committed, so
PostgreSQL discarded all of it: the file appeared in no table and the ledger stopped at batch
20. Spark had recorded batch 21 as planned (`offsets/21`) but not as finished (`commits/21`), so
on restart it ran batch 21 again with the same file, and its 43 events were stored once. Kill 2
had nothing in flight: batch 87 had committed 2 s before.

## Contributing factors

- **Nothing restarts the job by itself.** The job stays down until a person runs the runbook,
  so how long the numbers stay stale depends on how fast someone acts on the alert. (Since
  fixed: action 6, ADR-006.)
- **The status tooling assumed the Spark container was up.** `dc.sh exec spark` ran in another
  running container (the alert's) when the Spark container was down, so `job_status.sh`
  reported from the wrong place and `start_job.sh` printed "started" without starting
  anything. Fixed: `dc.sh` and `job_status.sh` during the rehearsal, `start_job.sh` just after it
  (its first test still printed "started"). All three refuse now, with exit 4
  (`evidence/drill1_rehearsal/refusal_check_20261220.txt`).
- **The reconcile's R1b check raced the running job.** Files stored after the reconcile had
  listed the folder were reported as "committed files no longer on disk" (7 files). Fixed: they
  are now counted as landed after the listing, not as missing.
- **Runbook step 2 listed batch numbers as text** (`10` before `2`), which made the highest
  batch hard to read. Fixed: the step now shows the highest numbers.
- **A restart has a cost.** The restarted job's first batch took 9.48 s (cold start), and the
  files that landed meanwhile arrive as one larger batch, so files land late for a minute or
  two after any restart.

## What went well

- The one-transaction write did its job: a kill in the middle of a write left nothing behind,
  and the re-run stored the batch exactly once.
- The alert fired from its own container even when the Spark container was gone, and sent one
  email to fire and one to clear each time, not one a minute.
- The runbook's steps found the in-flight batch and its file, and the reconcile proved the
  outcome three times (after each kill, and at the end).
- Both restarts needed only commands in the runbook; no table or checkpoint was edited by hand.

## Where we were lucky

- Kill 2 landed 2 s after a batch finished, so this rehearsal did not cover a container kill
  **during** a write (the process kill covered a mid-write rollback). Action 4 tested it
  afterwards: `evidence/drill1_container_kill_write/`.
- The person following the runbook was its author, so it has not been followed cold.

## Follow-up actions

| # | Action | Owner | Status |
|---|---|---|---|
| 1 | Make `dc.sh`, `job_status.sh` and `start_job.sh` refuse when the Spark container is down | Kemoko (pipeline owner) | done: the first two during the rehearsal, `start_job.sh` just after (`evidence/drill1_rehearsal/refusal_check_20261220.txt`) |
| 2 | Stop R1b reporting files stored during the reconcile as missing | Kemoko | done during the rehearsal |
| 3 | Show the highest batch numbers in runbook step 2 | Kemoko | done during the rehearsal |
| 4 | Rehearse a container kill **during** a write | Kemoko | done 20 Dec: in-flight batch rolled back, ran again once, reconciled (`evidence/drill1_container_kill_write/`) |
| 5 | Have a teammate follow `runbook.md` cold, and fix what they trip on | Kemoko, with a teammate | open: after submission, at the first session a teammate who has not seen the code is free (not run by 20 Dec) |
| 6 | Restart the job automatically after an unexpected stop, so stale time no longer waits on a person; the alert still fires if the restart fails | Kemoko | done 20 Dec: built and drilled on the real stack (`decisions/ADR-006-automatic-restart.md`, `evidence/supervisor_drill/`) |
| 7 | Replace this timeline with the instructor's drill 1 when it is run | Kemoko | open: the instructor's drills may come after submission; within a day of drill 1 being run |
