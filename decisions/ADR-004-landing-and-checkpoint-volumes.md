# ADR-004: Landing and checkpoint folders on Docker volumes, the generator in its own container

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Kemoko

## Context

The course rules for this lab require an ADR for any changed setting (the brief does not). The provided compose file mounts
`LANDING_DIR` and `CHECKPOINT_DIR` from folders on the host by default (`.env.example`:
`./landing`, `./checkpoints`). Its comments say Docker Desktop's shared folders are much slower
than a Linux filesystem on Windows and macOS, and offer the volumes `spark_landing` and
`spark_checkpoints` instead, set in `.env`, with the generator run inside the container for
the landing volume (`resources Module 5B/docker-compose.yml`, lines 72-79). The compose file
itself is unchanged. `docker/compose.override.yml` does three things: it points the Spark
build context back at the bundle's `spark/` folder, binds the bundle's `event_generator.py`
read-only (both because `scripts/dc.sh` runs Compose from the repo root), and mounts the repo's
`landing/` read-only at `/opt/kloudkart/landing_host`, as evidence.

Machine for every figure below: Spark container 2 CPU / 4 GB (`cpu.max 200000 100000`,
`memory.max 4294967296`), `local[2]`, trigger 5 s; host i7-10510U 4C/8T, 31.8 GiB; Docker
Desktop WSL2 VM 8 CPU / 15.5 GiB.

Folder listing, no job running, median of 7 (`evidence/listing/listing_bench.txt`):

| folder | where | files | Hadoop `listStatus` (timed alone) |
|---|---|---|---|
| `landing/live` | Windows bind mount (9p) | 598 | 4,655 ms |
| same 598 files | container filesystem | 598 | 16 ms |

Checkpoint `offsets` folder, 101 entries (`evidence/listing/checkpoint_listing_bench.txt`):
1,899 ms on the Windows bind mount, 6 ms on the container filesystem.

Real 20-minute runs at today's volume, one change per run (`latency_report.md`; probe seconds):

| run | landing | checkpoints | median | p99 | max | files > 30 s | triggers > 5 s |
|---|---|---|---|---|---|---|---|
| 1 | bind mount | bind mount | 7.17 | 25.16 | 30.03 | 1 of 399 | 96 |
| 2 | volume | bind mount | 6.22 | 11.14 | 16.81 | 0 | 64 |
| 3 | volume | bind mount | 6.43 | 14.47 | 19.41 | 0 | 69 |
| 4 | volume | volume | 3.99 | 7.64 | 15.66 | 0 | 1 |

In run 3, the trigger's `latestOffset` went from a median of 171 ms (minutes 0-5) to 3,922 ms
(minutes 10-15); in run 4 it stayed at 36 to 43 ms (`evidence/live3/`, `evidence/live4/`).
Every load step ran with both folders on volumes (`evidence/load/results.md`).

What moving the folders changes: the raw feed and the checkpoints live inside Docker volumes,
not in the Windows folder; the generator runs in its own container.

## Decision

- Both the landing folder and the checkpoints live on Docker volumes
  (`LANDING_DIR=spark_landing`, `CHECKPOINT_DIR=spark_checkpoints` in `.env`), and the generator
  runs in its own container writing to the landing volume. The compose file is unchanged: this
  is the option its own comments offer.
- Why: on the Windows bind mount, listing the folders cost seconds per trigger and grew as the
  run went on; with both on volumes, the same 20-minute run held a median of 3.99 s and a max
  of 15.66 s.

## Alternatives considered

### Alternative A: both on the Windows bind mount (the provided default)

- **How it would work:** `.env` as in `.env.example`. Measured: run 1.
- **Why it is attractive:** the default; the files are visible in Windows; nothing to
  configure.
- **Why it is rejected:** listing 598 files took 4,655 ms against 16 ms on the container's own
  filesystem. Run 1 had 96 triggers over 5 s, its median roughly doubled after minute 10, and
  one file took 30.03 s, over the target.

### Alternative B: landing on a volume, checkpoints on the bind mount

- **How it would work:** `LANDING_DIR=spark_landing` only. Measured: runs 2 and 3.
- **Why it is attractive:** it removes the larger cost (listing the feed) and keeps the
  checkpoint visible in Windows.
- **Why it is rejected:** the checkpoint's listing cost took over: in run 3 `latestOffset` went
  from a median of 171 ms to 3,922 ms after about 10 minutes, with 64 and 69 triggers over 5 s
  in runs 2 and 3. Both stayed under 30 s (max 16.81 s and 19.41 s), but got worse as the run
  went on.

### Alternative C: both on volumes

- **How it would work:** `LANDING_DIR=spark_landing`, `CHECKPOINT_DIR=spark_checkpoints`, the
  generator in its own container. Measured: run 4 and every load step.
- **Why it is attractive:** run 4 had 1 trigger over 5 s, medians flat at 3.61 to 4.33 s in
  every 5-minute slice, and `latestOffset` at 36 to 43 ms. Every load step ran this way.
- **Its limits:** the feed and the checkpoints are no longer files in the repo: they are read
  through the container, and `docker compose down -v` deletes them.

## Consequences

- **What this buys:** about four times the margin under the target at today's volume (p99
  7.64 s against 30 s), flat over the run, and the load-test headroom in ADR-005.
- **What this costs:** the raw feed is not in Windows or in git, so it has to be copied out
  of the volume to be kept as evidence; an on-call teammate needs the container commands that
  the runbook gives.
- **What it costs the client if I am wrong:** if the volumes are lost, the feed's files and
  the checkpoints go with them. The tables keep every stored event and every file's name and
  line count, so Nana's numbers survive, but the raw files to prove them again do not.
- **What would make me revisit this:** a native Linux host, where a bind mount has no 9p layer
  and may be fast enough (measure it first); a swap to a queue, which removes the landing
  folder; a folder holding far more files than one run's. That size was not built, so it was
  not measured; it would be measured before relying on this choice for it.

## What this survives

- **`docker compose down -v` or a lost volume:** not on its own: `down -v` removes the named
  volumes the Compose file declares, while plain `down` keeps them [S1], so both folders are
  gone. The
  runbook forbids `down -v` and `docker volume rm`. A lost checkpoint alone is survivable
  (ADR-001); a lost feed is not re-readable, though every stored event stays in PostgreSQL.
- **Keeping the raw feed as evidence:** the job only reads the folder and nothing deletes from
  it. The runs before run 2 are in the repo's `landing/`, mounted read-only at
  `/opt/kloudkart/landing_host`; a volume's runs have to be copied out of the container before
  any clean-up.
- **A grader reproducing from a fresh clone with only the feed and `.env`:** yes, as tested on
  20 Dec (`evidence/fresh_clone/`). The two settings are lines in `.env`, the compose file is
  unchanged, and Docker creates the volumes on `up`. With `.env.example`'s defaults the job
  still runs, on the bind mount, at run 1's figures.
- **The folder growing over weeks:** on a volume, listing stayed at tens of milliseconds over a
  20-minute run (run 4's `latestOffset`, which lists the folder, 36 to 43 ms; 598 files took
  16 ms to list on the container's own filesystem, `evidence/listing/listing_bench.txt`). One
  folder per run or per day, as the runs use now, keeps each listing near those sizes (up to
  598 files measured). Growth over weeks has not been measured.

## Sources

- [S1] Docker, `docker compose down`: by default removes containers and networks; `-v`
  (`--volumes`) also removes named volumes declared in the Compose file and anonymous volumes.
  https://docs.docker.com/reference/cli/docker/compose/down/
