# Supervisor drill, 2026-12-20 (00:32Z to 01:14Z)

Proves the improvement (runbook section 11: `start_supervised.sh`) on the real stack. Spark
container 2 CPU / 4 GB, local[2], trigger 5 s; generator at normal pace for 40 min in its own
one-off container; schema `supdrill`, stream `supdrill_v1`, folder
`/opt/kloudkart/landing/supdrill`; supervisor defaults; commit d9feefc; charger on. Also
running: Mailpit and the alert container. No 05A containers.

| Case | What was done | What the supervisor did | Kill to job running again | Longest file wait (backlog stored) | Alert |
|---|---|---|---|---|---|
| (a) process kill during a write | `drill_kill.py`: SIGKILL during batch 29's COPY | RESTART after 11.2 s | 26 s | 53.4 s (batch 30, 00:36:23.7Z) | FIRING 00:36:27Z, CLEARED 00:37:27Z |
| (b) container kill | `docker kill kk05b-spark-1` | CONTAINER_UP about 8 s after the kill (7.4 to 9.0 s: the kill landed between 00:40:13 and 00:40:14.6Z), ran `dc.sh up -d spark` | about 24 s (23.4 to 25.0 s) | 47.8 s (batch 77, 00:41:00.3Z) | FIRING 00:41:27Z, CLEARED 00:42:27Z |
| (c1) stop asked for with `stop_job.sh` | stop on a supervised stream | STOP, exited, no restart (checked 70 s) | - | - | fired while stopped, as it should |
| (c2) stop asked for with `stop_supervised.sh` | | STOP, exited, no restart (checked 60 s) | - | - | |
| (e) supervisor killed (`kill -9`) | | job kept running; restart logged TAKEOVER and ADOPT, one copy | - | - | |
| (d) crash loop | 4 kills, about a minute apart | RESTART 1, 2, 3, then GIVE_UP; job left down | - | - | FIRING 00:50:27Z (during the loop), CLEARED 00:54:27Z after the on-call restart |

A second `start_supervised.sh` for a running stream was refused (exit 1).

Reconciled after (a) (events 10,408), after (b) (17,114) and at the end: 799 files,
63,317 data lines, 62,050 events = scoreboard total, 1,753 purchases = scoreboard purchases,
355 quarantined, R1 to R8 all pass (`final_reconcile.txt`). No event was lost or counted
twice across 6 restarts.

Files: `timeline.txt` (every step, UTC), `supervisor.log`, `alert.log`, `job.log`,
`instructor_kill_process.txt`, `generator.log`, `final_reconcile.txt`.

Observations:
- With the supervisor, the time a crash costs is set by the restart (about 25 s) plus the cold
  first batch, not by a person. In the rehearsal without it, the longest waits were 61.3 s and 136.9 s (postmortem.md).
- The alert still fires after a supervised recovery: the files that waited about 50 s are
  counted at the next check. The emails go out after the backlog is already stored, and
  CLEARED follows about a minute later.
- A stop you ask for also fires the alert while the feed keeps landing.
