# Latency report: landed-to-queryable and load test

> DRAFT evidence tables, prepared with Claude; conclusions are the author's.

## What was measured and how

Landed-to-queryable for one file is the time from the file's modification time in the landing
folder (when it landed) to the moment an outside probe first sees that file's batch committed in
PostgreSQL. The probe (`jobs/ops/probe.py`) runs in the Spark container, lists the landing folder
every 1 s and asks PostgreSQL, as an analyst would, which files now have rows in the tables (a
file's `batch_files` row is written in the same transaction as its events). It records `probe_s`
(seen - landed; too high by at most one 1 s poll) and, as a cross-check, `job_s` (the job's own
commit time - landed). In run 1 the files were written by the host and committed in containers;
the measured clock offset host vs containers was -0.21 s to -0.58 s, each reading with an
uncertainty of +/- 0.27 s to +/- 0.70 s (`evidence/live/clock_skew.txt`). From run 2 on, file
times and commit times both come from the WSL2 VM clock (no host clock in the measure). Percentiles
are over files. "Today's volume" is the generator's default feed: 31,538 rows in files stamped
09:17:47Z to 09:37:46Z (1,199 s), about 26.3 events/s (`evidence/feed/normal_run_1.log`).

## Machine and limits

| item | value | evidence |
|---|---|---|
| Spark container | 2 CPU / 4 GB (cgroup `cpu.max 200000 100000`, `memory.max 4294967296`), `local[2]` | `evidence/live/latency_summary_live_v1.txt`, every `evidence/load/<step>/meta.txt` |
| Trigger | processing time, 5 s | same |
| PostgreSQL | PostgreSQL 16 container, no limit set | same |
| Host | Intel i7-10510U, 4 cores / 8 threads, 31.8 GiB | same |
| Docker Desktop VM | WSL2, 8 CPU / 15.5 GiB | same |
| Generator | run 1: on the host; run 2 on and all load steps: its own one-off container (own 2 CPU / 4 GB cgroup) | `evidence/feed/live_run_1.log`, `evidence/live2/latency_summary_live2_v1.txt`, `evidence/load/results.md` |
| Also running | the probe (1 s polls); nothing else stated | each latency summary header |
| Host CPU sampling | only from r1000_c, r1600_b, r2500, r5000, r10000 (`host_load.csv`); earlier steps and runs 1-4 have no host sampling | `evidence/load/<step>/host_load.csv` |

## Real runs at today's volume (20 minutes, default feed)

All four on the machine and limits above; one change per run. Probe seconds.

| run | landing | checkpoints | files | median | p95 | p99 | max | files > 30 s | triggers > 5 s | evidence |
|---|---|---|---|---|---|---|---|---|---|---|
| 1 | Windows bind mount (9p) | Windows bind mount (9p) | 399 | 7.17 | 14.38 | 25.16 | 30.03 | 1 | 96 | `evidence/live/latency_summary_live_v1.txt` |
| 2 | Docker volume | Windows bind mount (9p) | 400 | 6.22 | 10.07 | 11.14 | 16.81 | 0 | 64 | `evidence/live2/latency_summary_live2_v1.txt` |
| 3 | Docker volume | Windows bind mount (9p) | 400 | 6.43 | 10.72 | 14.47 | 19.41 | 0 | 69 | `evidence/live3/latency_summary_live3_v1.txt` |
| 4 | Docker volume | Docker volume | 400 | 3.99 | 6.31 | 7.64 | 15.66 | 0 | 1 | `evidence/live4/latency_summary_live4_v1.txt` |

Run 3 is run 2's setup with the trigger-timing log added (`evidence/live4/comparison_runs_1-4.txt`).
Run 1's one file over 30 s: `events_000215_20261217T143605.csv`, probe 30.031 s, job 29.398 s; it
followed a 12 s folder listing at 14:36:27Z (`evidence/live/latency_summary_live_v1.txt`,
`evidence/live4/comparison_runs_1-4.txt`).

Job's own measure (landed-to-commit, seconds), same runs:

| run | median | p95 | p99 | max |
|---|---|---|---|---|
| 1 | 6.63 | 13.91 | 24.20 | 29.40 |
| 2 | 5.74 | 9.54 | 10.68 | 16.68 |
| 3 | 6.00 | 10.56 | 13.91 | 18.57 |
| 4 | 3.49 | 5.68 | 7.29 | 14.94 |

Median by 5-minute slice of landing time (probe seconds; source `evidence/live4/comparison_runs_1-4.txt`,
matches each run's summary):

| run | 0-5 min | 5-10 min | 10-15 min | 15-20 min |
|---|---|---|---|---|
| 1 | 4.36 | 5.15 | 9.47 | 11.14 |
| 2 | 4.57 | 4.47 | 7.61 | 7.84 |
| 3 | 5.00 | 4.92 | 8.63 | 7.41 |
| 4 | 3.61 | 4.33 | 4.04 | 3.93 |

Max by 5-minute slice (probe seconds; from each run's summary file): run 1 9.45 / 11.15 / 30.03 /
15.15; run 2 16.81 / 10.29 / 11.14 / 11.76; run 3 15.18 / 10.73 / 14.47 / 19.41; run 4 15.66 /
7.34 / 6.25 / 6.99.

Each run reconciled (`evidence/reconcile/`, per `evidence/live4/comparison_runs_1-4.txt`).

**[YOUR CONCLUSION: did 30 s hold on a real run, and under which setup?]**

## What changed between runs

### Folder listing: Windows bind mount (9p) vs the container's own filesystem

Spark container 2 CPU / 4 GB, `local[2]`, no streaming job running, nothing else running
(`evidence/listing/listing_bench.txt`). Median of 7 runs, milliseconds.

| folder | where | files | Hadoop `listStatus` (v1, ms) | Hadoop `listStatus` timed alone (v2, ms) | Python `scandir` (v1 / v2, ms) |
|---|---|---|---|---|---|
| `/opt/kloudkart/landing/live` | Windows bind mount (9p) | 598 | 4,923 | 4,655 | 529 / 495 |
| `/tmp/listing_bench` (same 598 files) | container filesystem (overlay on VM ext4) | 598 | 743 | 16 | 2 / 2 |
| `/opt/kloudkart/landing` | Windows bind mount (9p) | 459 (v2: 461) | 2,386 | 1,795 | 351 / 395 |

Checkpoint folder, live2_v1 job running but idle, Spark 2 CPU / 4 GB
(`evidence/listing/checkpoint_listing_bench.txt`). Median of 7, milliseconds.

| folder | where | entries | Hadoop `listStatus` | Python `scandir` |
|---|---|---|---|---|
| `checkpoints/live2_v1/offsets` | Windows bind mount (9p) | 101 | 1,899 | 4 |
| copy of the same `offsets` | container filesystem | 101 | 6 | 0 |
| `checkpoints/live2_v1/commits` | Windows bind mount (9p) | 101 | 2,068 | 4 |

Run 1 Spark folder-listing warnings (a listing over 2 s): 61 in total; minutes 10-15: 6, max 11.99 s;
minutes 15-20: 36, max 3.13 s; minutes 20-25: 19, max 6.08 s. Runs 2, 3, 4: 0
(`evidence/live/latency_summary_live_v1.txt`, `evidence/live2/…`, `evidence/live3/…`, `evidence/live4/…`).

### Trigger time by part: run 3 (checkpoints on 9p) vs run 4 (checkpoints on a volume)

Median / p95 ms per 5-minute slice. `latestOffset` = list the folder; `addBatch` = read, clean and
write the batch; `walCommit`, `commitOffsets` = checkpoint writes; `triggerExecution` = whole trigger.
Sources: `evidence/live3/latency_summary_live3_v1.txt`, `evidence/live4/latency_summary_live4_v1.txt`.

| minutes | run | triggers | latestOffset | addBatch | walCommit | commitOffsets | triggerExecution |
|---|---|---|---|---|---|---|---|
| 0-5 | 3 | 59 | 171 / 403 | 967 / 2,657 | 129 / 259 | 177 / 454 | 1,486 / 3,682 |
| 0-5 | 4 | 59 | 36 / 55 | 893 / 2,373 | 25 / 108 | 26 / 101 | 996 / 2,566 |
| 5-10 | 3 | 59 | 197 / 4,077 | 1,043 / 1,496 | 146 / 321 | 190 / 627 | 1,773 / 5,513 |
| 5-10 | 4 | 60 | 38 / 56 | 734 / 1,177 | 22 / 37 | 24 / 44 | 828 / 1,304 |
| 10-15 | 3 | 53 | 3,922 / 4,733 | 1,040 / 1,787 | 182 / 300 | 173 / 352 | 5,588 / 7,172 |
| 10-15 | 4 | 60 | 41 / 59 | 732 / 1,212 | 23 / 31 | 22 / 39 | 832 / 1,346 |
| 15-20 | 3 | 58 | 3,351 / 4,658 | 998 / 1,582 | 173 / 310 | 182 / 290 | 4,848 / 6,007 |
| 15-20 | 4 | 60 | 43 / 63 | 742 / 1,057 | 22 / 35 | 22 / 39 | 848 / 1,205 |

Run 3: first trigger 15:49:17Z took 215 ms; first slow trigger (batch 109) at 15:58:20Z took 3,338 ms,
and every trigger after it was slow. The file source log `checkpoints/live3_v1/sources/0` held 112
entries after the run, oldest kept `119.compact` (`evidence/live3/latency_summary_live3_v1.txt`).
Run 4's `sources/0` held 120 entries (`evidence/live4/latency_summary_live4_v1.txt`).

**[YOUR CONCLUSION: what explains the difference between runs 1-3 and run 4, and what setup the job should run with?]**

## Re-upload during a live run

`--replay` of the live run 1 folder while the live_v1 job ran, same machine and limits as run 1
(landing and checkpoints on the Windows bind mount). 199 files re-uploaded, landed
15:06:34Z-15:07:54Z (`evidence/feed/replay_live_1.log`, `evidence/replay_live/latency_summary_replay.txt`).

| measure | value | evidence |
|---|---|---|
| landed-to-queryable, probe (s): median / p95 / p99 / max | 15.52 / 20.39 / 21.63 / 22.03 | `evidence/replay_live/latency_summary_replay.txt` |
| landed-to-commit, job (s): median / p95 / p99 / max | 15.12 / 19.99 / 21.58 / 21.98 | same |
| files over 30 s | 0 | same |
| batches with files; files per batch median / max | 9; 24 / 27 | same |
| Spark folder-listing warnings during the replay | 39 (max 9.21 s) | same |
| events before / after | 30,887 / 30,887 | `evidence/replay_live/counts.txt` |
| purchase events; purchase GHS before / after | 867 / 867; 1,893,949.02 / 1,893,949.02 | same |
| scoreboard views / cart adds / purchases, before and after | 25,973 / 4,047 / 867, unchanged | same |
| event_sources before / after | 31,129 / 46,843 | same |
| quarantine rows before / after | 179 / 265 | same |
| files committed before / after | 399 / 598 | same |
| byte-identical check of re-uploaded vs original files | 199 pairs, 0 differ | same |

**[YOUR CONCLUSION: what the re-upload did to freshness and to the numbers Nana sees]**

## Load test

Every step: Spark container 2 CPU / 4 GB (cgroup), `local[2]`, trigger 5 s; landing and checkpoints on
Docker volumes; generator in its own one-off container (own 2 CPU / 4 GB); PostgreSQL 16 (no limit);
host i7-10510U 4C/8T, 31.8 GiB; WSL2 VM 8 CPU / 15.5 GiB. 5-minute generator run per step. Latency
from the outside probe (1 s polls). Spark CPU is the mean of `docker stats` every 2 s while the
generator ran, in % of one core (limit 200 %). Host CPU is % of 8 threads. "Steady-state p99" covers
files that landed 2 minutes or more after the generator started. "Catch-up" is seconds after the
generator stopped until every file was committed. Repeats are separate rows. Per-step files:
`evidence/load/<step>/` (`meta.txt`, `latency_summary.txt`, `generator.log`, `docker_stats.csv`,
`host_load.csv`, `reconcile.txt`).

| step | rate asked (ev/s) | flash | rate achieved (ev/s) | files / rows | landed-to-queryable s: median / p99 / max (whole step) | steady-state p99 s (from min 2) | catch-up s | Spark CPU mean % | host CPU mean % (VM load) | triggers > 5 s | reconciled | limit observed (facts) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| x1 | 26 | no | 26 | 99 / 7,805 | 4.3 / 18.1 / 18.1 | 6.8 | 0 | 39 | not sampled | 1 | yes | 0 files > 30 s; max 18.15 s in minute 0-1 (first trigger 13.6 s p95) |
| x2 | 53 | no | 53 | 203 / 15,940 | 4.0 / 9.6 / 11.4 | 6.6 | 1 | 35 | not sampled | 1 | yes | 0 files > 30 s; max 11.44 s in minute 0-1 |
| x3 | 79 | no | 79 | 300 / 23,766 | 4.2 / 11.3 / 12.6 | 6.9 | 4 | 38 | not sampled | 1 | yes | 0 files > 30 s; max 12.61 s in minute 0-1 |
| x3flash_r2 | 158 | yes | 158 | 272 / 47,410 | 5.7 / 19.4 / 21.8 | 10.1 | 6 | 83 | not sampled | 3 | yes | 0 files > 30 s; max 21.84 s in minute 0-1; batch write max 13.13 s |
| r400 | 400 | no | 400 | 1,488 / 120,080 | 6.3 / 28.1 / 30.8 | 8.2 | 6 | 100 | not sampled | 4 | yes | start-up backlog: 5 files > 30 s, all landed 11:16:55Z (minute 0-1); minutes 1-5 max 9.10 s |
| r1000 | 1,000 | no | 1,000 | 3,716 / 300,027 | 19.8 / 48.3 / 51.4 | 25.0 | 12 | 150 | not sampled | 23 | yes | 911 files > 30 s; minute medians 38.3 / 27.7 / 17.7 / 16.0 / 15.7 s; 23 batches, median 136 files, getBatch median 2.5-7.8 s per minute |
| r1000_c | 1,000 | no | 1,000 | 3,716 / 300,027 | 5.5 / 15.6 / 18.5 | 7.9 | 4 | 71 | 31 (1.9) | 2 | yes | 0 files > 30 s; max 18.55 s in minute 0-1; 60 batches, median 62 files |
| r1600 | 1,600 | no | 1,600 | 5,928 / 480,062 | 19.2 / 90.9 / 93.7 | 31.3 | 8 | 116 | not sampled | 9 | yes | 2,386 files > 30 s; first two triggers 32.5 s and 49.4 s; minute medians 72.8 / 52.2 / 12.2 / 12.0 / 5.9 s; 63 files > 30 s after minute 2; minute 4-5 max 9.33 s |
| r1600_b | 1,600 | no | 1,600 | 5,928 / 480,062 | 7.3 / 25.0 / 26.5 | 9.6 | 5 | 106 | 40 (1.2) | 8 | yes | 0 files > 30 s; max 26.53 s in minute 0-1; minutes 1-5 max 12.05 s |
| r2500 | 2,500 | no | 2,500 | 9,266 / 750,044 | 9.0 / 33.2 / 35.0 | 10.7 | 10 | 135 | 40 (2.1) | 26 | yes | start-up backlog: 295 files > 30 s, all in minute 0-1 (minute 0-1 max 35.05 s; minute 1-2 max 20.06 s); minutes 2-5 max 11.34 s |
| r5000 | 5,000 | no | 5,000 | 18,547 / 1,500,012 | 186.4 / 323.5 / 326.5 | 324.8 | 243 | 146 | 44 (1.9) | 6 | yes | 18,282 files > 30 s; latency grew by minute (medians 66.7 / 124.5 / 222.3 / 188.2 / 272.5 s); 6 batches of up to 5,795 files; trigger durations 20.9 / 36.1 / 60.5 / 94.1 / 158.0 / 167.7 s; generator achieved target |
| r10000 | 10,000 | no | 10,000 | 37,163 / 3,000,072 | 265.1 / 310.9 / 311.9 (11,573 committed files only) | n/a: no file landed after minute 2 was committed | did not drain in 600 s (603) | 141 | 46 (2.2) | 3 | NO (R1a: 25,590 files never committed) | 11,573 of 37,163 files committed in 3 batches (up to 8,828 files) when the harness stopped the job; oldest pending file waited 807.8 s; a trigger took 239.5 s; generator achieved target |

Other per-step facts:

| step | p95 s (whole step) | files > 30 s | Spark CPU % mean / p95 / max | PostgreSQL CPU % mean / p95 / max | Spark mem max | evidence |
|---|---|---|---|---|---|---|
| x1 | 8.9 | 0 | 39 / 185 / 200 | 3 / 10 / 37 | 1.097 GiB | `evidence/load/results.md` |
| x2 | 6.5 | 0 | 35 / 171 / 191 | 2 / 11 / 14 | 1.381 GiB | same |
| x3 | 6.6 | 0 | 38 / 164 / 202 | 4 / 13 / 30 | 1.368 GiB | same |
| x3flash_r2 | 10.1 | 0 | 83 / 186 / 201 | 9 / 30 / 98 | 1.27 GiB | same |
| r400 | 18.9 | 5 | 100 / 197 / 209 | 9 / 33 / 70 | 1.532 GiB | same |
| r1000 | 43.4 | 911 | 150 / 199 / 204 | 21 / 93 / 103 | 1.493 GiB | same |
| r1000_c | 9.9 | 0 | 71 / 182 / 199 | 10 / 38 / 114 | 1.441 GiB | `evidence/load/results.md` |
| r1600 | 80.4 | 2,386 | 116 / 197 / 205 | 17 / 94 / 123 | 1.51 GiB | same |
| r1600_b | 19.5 | 0 | 106 / 196 / 199 | 16 / 64 / 83 | 1.34 GiB | same |
| r2500 | 27.7 | 295 | 135 / 195 / 201 | 17 / 82 / 103 | 1.532 GiB | same |
| r5000 | 311.6 | 18,282 | 146 / 197 / 212 | 18 / 101 / 115 | 2.215 GiB | `evidence/load/results.md` |
| r10000 | 307.2 | 11,368 | 141 / 198 / 205 | 21 / 100 / 109 | 2.306 GiB | same |

Steady-state (files landed 2 minutes or more after the generator started), probe seconds
(`evidence/load/results.md`, steady-state table):

| step | files | median | p95 | p99 | max | files > 30 s |
|---|---|---|---|---|---|---|
| x1 | 61 | 3.8 | 5.9 | 6.8 | 6.8 | 0 |
| x2 | 124 | 3.8 | 6.3 | 6.6 | 6.7 | 0 |
| x3 | 182 | 4.2 | 6.5 | 6.9 | 7.5 | 0 |
| x3flash_r2 | 171 | 5.4 | 7.9 | 10.1 | 10.5 | 0 |
| r400 | 902 | 5.7 | 8.0 | 8.2 | 9.1 | 0 |
| r1000 | 2,275 | 16.5 | 22.2 | 25.0 | 26.9 | 0 |
| r1000_c | 2,250 | 5.3 | 7.6 | 7.9 | 8.8 | 0 |
| r1600 | 3,605 | 7.7 | 26.7 | 31.3 | 33.2 | 63 |
| r1600_b | 3,592 | 6.5 | 9.0 | 9.6 | 10.6 | 0 |
| r2500 | 5,591 | 7.8 | 10.1 | 10.7 | 11.3 | 0 |
| r5000 | 11,238 | 244.1 | 317.5 | 324.8 | 326.5 | 11,238 |
| r10000 | 0 committed | n/a | n/a | n/a | n/a | n/a |

### Runs excluded

| run | what happened | figures it produced | evidence |
|---|---|---|---|
| x3flash (158 ev/s, flash) | host paused mid-step (laptop sleep or Docker pause): files 235-240 landed 17:04:27-32Z and were stored 18:50:54Z; generator's 5-minute run ended 18:50:58Z, its own clock counted 512 s | achieved 83 ev/s of 158; max 6,391.3 s | `evidence/load/invalid/x3flash_host_paused/INVALID.txt`, `generator.log` |
| r1000_b (1,000 ev/s) | whole machine stalled 12:07:20Z-12:09:46Z (no samples from the Windows CPU counter or docker stats; host CPU 60-100 % around it); generator ran 423 s for a 5-minute step | achieved 670 ev/s of 1,000; minute 4-5 latency 145-147 s | `evidence/load/invalid/r1000_b_host_stalled/INVALID.txt`, `generator.log` |

Both were re-run: x3flash as x3flash_r2, r1000_b as r1000_c.

**[YOUR CONCLUSION: where does freshness break, what limits it, and is the generator the limit?]**

**[YOUR CONCLUSION: why r1000 and r1600 differ from their repeats r1000_c and r1600_b, and which figures count]**

## Disagreements in the evidence

- Up to commit f92b0f1, `evidence/load/results.md` was missing main-table rows for r1000_c, r1600,
  r1600_b and r2500 (`jobs/ops/steady_state.py` cut off everything after its heading, including rows
  `load_result.py` had added at the end). Both scripts were fixed and the file rebuilt from every
  step folder; the rebuilt rows match the figures recomputed by hand from each step's CSVs.
- r5000 `meta.txt` records `caught_up=yes catchup_s=243` and `state=STALE` at the same check. Both
  hold: every file was stored 243 s after the generator stopped (caught up), and the freshness check
  looks at the worst landed-to-commit time of recent files (323.8 s), which was over threshold.

## Open items

**[YOUR CONCLUSION: whether to test a cap on files per trigger (`maxFilesPerTrigger`) against the runaway batch sizes at 5,000 and 10,000 ev/s, and what it would show]**

**[YOUR CONCLUSION: whether the start-up backlog (minute 0-1) counts against the 30 s target, and what that means for restarts in production]**

**[YOUR CONCLUSION: whether the steps without host sampling (x1 to r1600) need repeating]**

**[YOUR CONCLUSION: what freshness level to promise Nana at today's volume and at flash-sale volume]**
