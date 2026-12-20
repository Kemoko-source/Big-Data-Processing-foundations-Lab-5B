# ADR-006: Restart the job automatically after an unexpected stop, with a limit (improvement beyond the brief)

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Kemoko

## Context

Nana wants a system that "copes without me calling anyone" (brief). Before this change, a
crashed job stayed down until a person followed `runbook.md` section 5. In the drill 1
rehearsal, with the responder already waiting for the kill, the longest a file waited was
61.3 s after a process kill and 136.9 s after a container kill (`postmortem.md`). In a real
incident the delay is the alert's minute or so, plus however long the person takes to react,
plus about two minutes to catch up. At night or during a flash sale, that middle term is the
one that hurts.

The Spark container's main process is `sleep infinity`; the job is started inside it with
`docker compose exec` (`resources Module 5B/docker-compose.yml`, `scripts/submit.sh`). So when
the job dies, the container keeps running.

As built: a supervisor on the host, one per stream (`scripts/supervise.sh`, rules in
`jobs/ops/supervisor_rules.py`, `runbook.md` section 11). Every 10 s it checks that the job's
process is in the Spark container. If the job is gone and nobody asked for a stop, it waits
10 s and restarts the job under the same stream name, first starting the container again if it
was killed. A stop asked for with `stop_job.sh` or `stop_supervised.sh` leaves a stop file, and
the supervisor then exits instead. After 3 restarts within 15 minutes it gives up and leaves
the job down, so the freshness alert brings a person.

Drilled on the real stack, 20 Dec 2026, 00:32 to 01:14Z (`evidence/supervisor_drill/`): Spark
container 2 CPU / 4 GB, `local[2]`, trigger 5 s; generator at the normal pace in its own
container; alert running.

| Case | Supervisor | Kill to job running again | Longest file wait | Reconciled |
|---|---|---|---|---|
| (a) process `kill -9` during batch 29's write | RESTART 11.2 s after the kill | 26 s | 53.4 s | yes, 10,408 events |
| (b) `docker kill` of the Spark container | CONTAINER_UP about 8 s after the kill | about 24 s | 47.8 s | yes, 17,114 events |
| (c) stop asked for, with either stop command | STOP, exited, no restart | - | - | - |
| (d) 4 kills about a minute apart | 3 restarts, then GIVE_UP; job left down | - | - | - |
| (e) supervisor itself killed | job kept running; a new supervisor took over and adopted it, one copy | - | - | - |
| End of run | | | | yes: 799 files, 62,050 events = scoreboard, 1,753 purchases, all checks pass |

## Decision

- The live stream runs under a supervisor on the host that restarts the job after an
  unexpected stop, including a killed Spark container, and never after a stop someone asked
  for.
- It is bounded: after 3 restarts within 15 minutes it gives up and leaves the alert to bring a
  person, because a fault that keeps coming back is not fixed by restarting.
- What it is worth to Nana: a crash no longer waits for someone to notice and act. In the drill
  the job was running again about 24 to 26 s after a kill, with no person involved, and after a
  single crash no file waited longer than 53.4 s (64.6 s while it restarted in the deliberate crash loop, (d); 86.4 s after it gave up and the
  on-call restarted it; 74.4 s in the later container kill during a write, on battery,
  `evidence/drill1_container_kill_write/`). Without it, the same crash costs her a minute or more of alert,
  plus a person's reaction time, plus about two minutes.

## Alternatives considered

### Alternative A: no automatic restart; the on-call follows the runbook (before this change)

- **How it would work:** as rehearsed on 19 Dec (`postmortem.md`).
- **Why it is attractive:** nothing new to run or maintain; a person sees every crash.
- **Why it is rejected:** the stale time depends on a person being awake and free. The best
  case measured, with the person waiting for the kill, was 61.3 s and 136.9 s of delay; a real
  incident is longer.

### Alternative B: a Docker restart policy on the Spark container

- **How it would work:** a `restart:` setting in `docker/compose.override.yml`, so the
  provided compose file stays unchanged.
- **Why it is attractive:** built into Docker; no code of ours.
- **Why it is rejected:** a restart policy restarts a *container* when it exits [S1]. The job
  is not the container's main process (that is `sleep infinity`), so when the job dies the
  container does not exit and nothing restarts. After a container kill the policy would bring
  the container back, but not the job inside it.

### Alternative C: the same supervisor with no limit on restarts

- **How it would work:** as built, but without the give-up: after every unexpected stop it
  waits 10 s and restarts the job, however often that happens. Not built.
- **Why it is attractive:** it never leaves the job down.
- **Why it is rejected:** a cause that persists (the database down, a checkpoint the job
  refuses) would produce restart after restart and alert after alert, hiding the fault behind
  activity. A restart is safe for the numbers (every reconcile passed after six restarts), so
  the limit is there to get a person's attention, not to protect the data.

### Alternative D: a supervisor inside the Spark container

- **How it would work:** the same checks and restarts, run as a second process inside the Spark
  container next to the job instead of on the host. Not built.
- **Why it is attractive:** no host process; it starts with the container.
- **Why it is rejected:** it dies with the container, so it cannot recover from a container
  kill, which is case (b).

## Consequences

- **What this buys:** the cost of a crash is set by the restart (about 25 s) plus the cold first
  batch (7.5 to 8.3 s in the drill), not by a person. The longest file waits dropped from
  61.3 s and 136.9 s (rehearsal, responder waiting) to 53.4 s and 47.8 s (supervised).
- **What this costs:**
  - One more process on the host, started with `start_supervised.sh` instead of `start_job.sh`.
  - To stop containers on purpose, the supervisor has to be stopped first: a container stopped
    with `docker kill` or `dc.sh stop` looks like a crash, and the supervisor brings it back.
  - After the host restarts, nothing is supervised until someone runs `start_supervised.sh`.
  - The alert still fires after a crash the supervisor has already fixed: in case (a), the
    `[FIRING]` email went out 3 s after the backlog was stored, and `[CLEARED]` a minute later.
    I keep that pair on purpose: it records that a crash happened and how long the numbers were
    behind, and suppressing it could hide a real failure.
- **What it costs the client if I am wrong:** if it restarted a job someone meant to stop, the
  job would run when it should not; the stop file prevents this, and both stop commands were
  drilled. If it looped, it is bounded at 3 restarts before a person is called.
- **What would make me revisit this:** a move to a host with a proper service manager, which
  could take over the supervisor's job; or crashes that one more restart would have fixed
  after a give-up.

## What this survives

- **A process kill mid-write:** yes, drilled (a). The batch in flight rolled back and ran again
  once (ADR-001); reconciled.
- **A container kill:** yes, drilled (b): the supervisor started the container and then the
  job; reconciled.
- **A stop someone asked for:** yes, drilled (c): no restart.
- **The supervisor itself killed:** the job keeps running unsupervised; a new supervisor takes
  over its lock and adopts the job without starting a second copy, drilled (e).
- **A crash loop:** bounded, drilled (d): 3 restarts, then down, and the alert reaches a person.
- **The database down:** drilled on 20 Dec, with the database container stopped for 120 s
  (`evidence/drill_db_outage/`). Restarts 1 and 2 failed while it was down; restart 3 came one
  second after it was back and worked; the alert fired and cleared; reconciled. With the default
  settings an outage of about 2 minutes or more uses up the 3 restarts, the supervisor gives up,
  and the alert, already firing, brings the on-call engineer.
- **`docker compose down`:** the supervisor stands down (`STAND_DOWN`) and does not bring the
  stack back. Docker not answering: it waits (`WAIT`) and restarts nothing. Both were drilled
  as a simulation: the real `supervise.sh`, with a stand-in for the `docker` command, because
  stopping Docker Desktop stops every container on the machine
  (`evidence/supervisor_drill/docker/`).
- **A host restart:** out of scope for the supervisor. Nothing is supervised until
  `start_supervised.sh` is run again, and runbook section 11 says to do that after a restart.

## Sources

- [S1] Docker, "Start containers automatically": restart policies restart a container when it
  exits or when the daemon restarts, and apply only to containers.
  https://docs.docker.com/engine/containers/start-containers-automatically/
