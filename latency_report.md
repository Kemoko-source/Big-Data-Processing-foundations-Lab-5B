# Latency report: landed-to-queryable and load test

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
| Host CPU sampling | Spark steps r1000_c, r1600_b, r2500, r5000, r10000 and x3flash_r3; every poller step (p5_x1, p5_x3, p5_x3flash, p5_r400, p5_r1000_b, p5_r2500, p5_r5000, p5_r5000_b, p60_x1); two invalid runs (`host_load.csv`). Defender CPU also in x3flash_r3 and p5_r5000_b (`security_cpu.csv`). The earlier Spark steps (x1, x2, x3, x3flash_r2, r400, r1000, r1600) and runs 1-4 have no host sampling | `evidence/load/<step>/host_load.csv` |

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

Measured (Spark 2 CPU / 4 GB, `local[2]`, trigger 5 s): runs 2, 3 and 4 had 0 files over 30 s (max 16.81 s, 19.41 s and 15.66 s). Run 1 had 1 of 399 files over 30 s (30.03 s, after a 12 s folder listing), with p99 25.16 s.

**Conclusion:** yes. At today's volume the 30 s target held on real 20-minute runs: in runs 2, 3
and 4 no file went over (max 16.81 s, 19.41 s and 15.66 s), and in run 1, 398 of 399 files
made it; the one miss, 30.03 s by a probe that polls every 1 s, followed a 12 s folder listing
on the Windows bind mount. The setup that holds it with a wide margin is run 4's, landing and
checkpoints on Docker volumes: median 3.99 s, p99 7.64 s, max 15.66 s, at Spark 2 CPU / 4 GB,
`local[2]`.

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
(`evidence/live/latency_summary_live_v1.txt`, `evidence/live2/latency_summary_live2_v1.txt`, `evidence/live3/latency_summary_live3_v1.txt`,
`evidence/live4/latency_summary_live4_v1.txt`).

### Trigger time by part: run 3 (checkpoints on 9p) vs run 4 (checkpoints on a volume)

Median / p95 ms per 5-minute slice. `latestOffset` = list the folder; `addBatch` = read, clean and
write the batch; `walCommit`, `commitOffsets` = checkpoint writes; `triggerExecution` = whole trigger.
Sources: `evidence/live3/latency_summary_live3_v1.txt`, `evidence/live4/latency_summary_live4_v1.txt`.

| minutes | run | triggers | latestOffset | addBatch | walCommit | commitOffsets | triggerExecution |
|---|---|---|---|---|---|---|---|
| 0-5 | 3 | 59 | 171 / 403 | 967 / 2,657 | 129 / 259 | 177 / 454 | 1,486 / 3,682 |
| 0-5 | 4 | 59 | 36 / 55 | 893 / 2,373 | 25 / 108 | 26 / 101 | 996 / 2,566 |
| 5-10 | 3 | 59 | 197 / 4,077 | 1,043 / 1,496 | 146 / 321 | 190 / 627 | 1,773 / 5,513 |
| 5-10 | 4 | 60 | 38 / 50 | 734 / 1,070 | 22 / 34 | 24 / 39 | 828 / 1,185 |
| 10-15 | 3 | 53 | 3,922 / 4,733 | 1,040 / 1,787 | 182 / 300 | 173 / 352 | 5,588 / 7,172 |
| 10-15 | 4 | 60 | 41 / 56 | 732 / 1,087 | 23 / 30 | 22 / 38 | 832 / 1,202 |
| 15-20 | 3 | 58 | 3,351 / 4,658 | 998 / 1,582 | 173 / 310 | 182 / 290 | 4,848 / 6,007 |
| 15-20 | 4 | 60 | 43 / 61 | 742 / 1,016 | 22 / 30 | 22 / 38 | 848 / 1,124 |

Run 3: first trigger 15:49:17Z took 215 ms; first slow trigger (batch 109) at 15:58:20Z took 3,338 ms,
and every trigger after it was slow. The file source log `checkpoints/live3_v1/sources/0` held 112
entries after the run, oldest kept `119.compact` (`evidence/live3/latency_summary_live3_v1.txt`).
Run 4's `sources/0` held 120 entries (`evidence/live4/latency_summary_live4_v1.txt`).

Measured: runs 1 to 3 (checkpoints on the Windows bind mount) had 96, 64 and 69 triggers over 5 s, and their medians rose 1.5 to 2.2 times after minute 10 (run 1 about 2.2 times, runs 2 and 3 1.5 to 1.75 times). Run 4 (checkpoints on a Docker volume) had 1 trigger over 5 s and medians of 3.61 to 4.33 s in every 5-minute slice. In run 3, `latestOffset` went from a median of 171 ms (minutes 0-5) to 3,922 ms (minutes 10-15); in run 4 it stayed at 36 to 43 ms. Listing the checkpoint `offsets` folder took 1,899 ms on the bind mount and 6 ms on the container filesystem.

**Conclusion:** listing folders on the Windows bind mount (9p). Each trigger lists the feed folder
and reads and writes the checkpoint, and on 9p both cost seconds and grow with the number of
entries: run 1 paid for the feed listing (61 listing warnings, up to 11.99 s); runs 2 and 3,
with the feed on a volume, paid for the checkpoint instead, and their `latestOffset` jumped
from about 0.2 s to 3 to 4 s around batch 109, once the `offsets` and `commits` folders held
about 100 entries (listing those took about 2 s on 9p against 6 ms on the container's
filesystem). Run 4 moved both to volumes and the cost disappeared: `latestOffset` 36 to 43 ms,
medians flat. The job runs with both folders on volumes (ADR-004).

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

Measured (run 1's setup: landing and checkpoints on the bind mount): the 199 re-uploaded files were committed with a median of 15.52 s and a max of 22.03 s, 0 over 30 s. Events, purchases (867; GHS 1,893,949.02) and the scoreboard counts were unchanged. `event_sources` rose by 15,714 (31,129 to 46,843), quarantine by 86 (179 to 265), and files committed by 199 (399 to 598).

**Conclusion:** the re-upload slowed freshness but did not break it, and changed none of Nana's
numbers. 199 files arrived in 80 s, about 2.5 a second against one every 3 s normally, so the
job took them in 9 batches of up to 27 files: median 15.52 s, max 22.03 s, 0 over 30 s, on run
1's slower bind-mount setup. Events, purchases (867; GHS 1,893,949.02) and every scoreboard
count stayed the same; only the audit tables grew (event copies +15,714, quarantine +86, files
+199), which is the record that the re-upload happened.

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
| x3 | 79 | no | 79 | 300 / 23,766 | 4.2 / 10.4 / 12.6 | 6.9 | 4 | 38 | not sampled | 1 | yes | 0 files > 30 s; max 12.61 s in minute 0-1 |
| x3flash_r2 | 158 | yes | 158 | 272 / 47,410 | 5.7 / 19.4 / 21.8 | 10.1 | 6 | 83 | not sampled | 3 | yes | 0 files > 30 s; max 21.84 s in minute 0-1; batch write max 13.13 s |
| x3flash_r3 (repeat, 20 Dec) | 158 | yes | 158 | 272 / 47,410 | 4.8 / 19.2 / 20.5 | 7.5 | 5 | 58 | 39 (0.4); Defender busy throughout, `evidence/load/x3flash_r3/HOST_NOTE.txt` | 1 | yes | 0 files > 30 s; max 20.50 s in minute 0-1; batch write max 13.13 s |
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
| x3flash_r3 | 8.4 | 0 | 58 / 189 / 204 | 8 / 24 / 72 | 1.244 GiB | same |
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
| x3flash_r3 | 171 | 4.4 | 6.8 | 7.5 | 7.5 | 0 |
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

Measured: steady-state p99 stayed under 30 s at every step up to r2500 (10.7 s), except r1600 (31.3 s; its repeat r1600_b: 9.6 s). At r5000 all 11,238 steady-state files were over 30 s (p99 324.8 s), and at r10000 no file that landed after minute 2 was committed. Spark CPU mean was 135 to 146 % of the 200 % limit from r2500 to r10000, and PostgreSQL CPU mean 17 to 21 %. The generator achieved its target rate at every valid step.

**Conclusion:** freshness holds in steady state up to 2,500 ev/s (p99 10.7 s) and breaks between
2,500 and 5,000 ev/s. At 5,000, every steady-state file was over 30 s and latency grew minute
by minute; at 10,000, nothing that landed after minute 2 was stored. The limit is the job in
its 2-CPU container, not PostgreSQL (mean 17 % to 21 % of one core) and not the host (40 % to
46 % of 8 threads): Spark ran near its 200 % cap while batches ran (p95 195 % to 198 %), and once
a batch takes longer than the files take to arrive, the next batch picks up more files and
takes longer still (6 batches of up to 5,795 files at 5,000 ev/s). Part of each batch is
single-threaded (rows pass through the driver to one database connection); how much of the
limit that is was not separated. The generator is not the limit: it achieved its target at
every valid step, 10,000 ev/s included.

Measured: r1000 against r1000_c: whole-step p99 48.3 s against 15.6 s, 23 batches against 60, Spark CPU mean 150 % against 71 %. r1600 against r1600_b: whole-step p99 90.9 s against 25.0 s, with r1600's first two triggers taking 32.5 s and 49.4 s. Host CPU was not sampled for r1000 or r1600.

**Conclusion:** the two pairs differ for different reasons (`evidence/load/per_file_cost.txt`,
from `jobs/ops/per_file_cost.py` over each step's `job.log`).

- **r1000 against r1000_c: r1000 was slower per file.** Same rate, files and limits, but per file
  r1000 took 1.8 times as long to read, clean and write (`took`, total and median per batch),
  2.0 to 2.1 times as long per whole trigger, and 2.7 times as long to list and plan files
  (`getBatch`). Slower batches let more files pile up, so it ran 23 batches (median 136 files)
  against 60 (median 62). The likely cause is a busier host: r1000's host was not sampled, two
  other runs that day were thrown out for whole-machine stalls, and r1000_c's host was measured
  (Windows CPU mean 31 %). It cannot be proved for r1000.
- **r1600 against r1600_b: not slower per file** (0.8 to 1.4 times, depending on the measure).
  r1600 lost its first minutes: its first two triggers took 32.5 s and 49.4 s, and the backlog
  they built took until about minute 4 to clear (minute medians 72.8 / 52.2 / 12.2 / 12.0 /
  5.9 s), which is where its 63 steady-state files over 30 s come from.

Both pairs are reported. The repeats are the capacity figures; r1000 shows what a busier laptop
does to the same job (steady-state p99 25.0 s, still under 30 s), and r1600 shows that a slow
start can keep files late for minutes, not only for the first one (steady-state p99 31.3 s).

## Freshness alert

Demonstrated on a real run, 19 Dec 2026 (`evidence/alert/20261219T185918Z/`): Spark container
2 CPU / 4 GB, `local[2]`, trigger 5 s; the alert in its own container (same image and limits);
generator at the normal pace; Mailpit running. The job was stopped for 33 minutes to force the
alert, then started again.

| Setting | Value | Why |
|---|---|---|
| Measure | landed-to-stored time of each file stored since the last check, and the wait of each file not yet stored | a stopped job stores nothing, so waiting files must count, or a dead job would look quiet |
| Threshold | 30 s | Nana's target; no lower figure, so the alert means the promise was broken |
| Check interval | 30 s | a problem is seen within a minute or so without checking more often than batches happen |
| Fires after | 2 late checks in a row | one slow batch does not page anyone: run 1's single 30.03 s file and the start-up backlog at today's volume (max 18.15 s) stay quiet |
| Repeats | every 30 min while late | an alert that fires every minute of a flash sale is ignored; one reminder per half hour says it is still open |
| Clears | after 2 on-time checks in a row, with how long it lasted | the clear email gives the window to pass on to Nana's analyst |
| Channel | email to `oncall-data@kloudkart.example` (Mailpit) | an inbox someone on call reads |
| First responder | the on-call data engineer | first action: `job_status.sh`, then runbook section 4 |

What happened (`alert.log`, `emails.txt`, `meta.txt`):

| UTC | Event |
|---|---|
| 19:04:37 | job stopped (last batch stored 19:04:38) |
| 19:05:28 | first late check (oldest file waiting 51 s) |
| 19:05:58 | `[FIRING]` email, 81 s after the stop; 27 files waiting, oldest 81 s |
| 19:36:27 | `[STILL FIRING, 31 min 00 s]` reminder: the only repeat in 34 minutes, not 69 emails |
| 19:37:41 | job started again |
| 19:39:57 | `[CLEARED]` email, 2 min 16 s after the restart: late for 34 min 30 s, worst delay 2,043 s |
| 19:47:12 | reconcile `# RECONCILED`: nothing lost or counted twice during the outage |

The drill 1 rehearsal confirmed the detection time: the alert fired 60 s after the job was
killed and 78 s after the whole Spark container was killed (`runbook.md`, section 10). At
flash-sale volume no steady-state file went over 30 s (x3flash_r2), so a normal flash sale does
not set it off: it fires for a real problem, not for busy traffic.

**Conclusion:** the alert reaches a person within about 1 to 1.5 minutes of the scoreboard
going stale, sends 3 emails for a 34-minute outage rather than one a minute, and clears by
itself once the job catches up. The on-call data engineer acts on it; their first step is the
status check in runbook section 4.

## Disagreements in the evidence

- Up to commit f92b0f1, `evidence/load/results.md` was missing main-table rows for r1000_c, r1600,
  r1600_b and r2500 (`jobs/ops/steady_state.py` cut off everything after its heading, including rows
  `load_result.py` had added at the end). Both scripts were fixed and the file rebuilt from every
  step folder; the rebuilt rows match the figures recomputed by hand from each step's CSVs.
- r5000 `meta.txt` records `caught_up=yes catchup_s=243` and `state=STALE` at the same check. Both
  hold: every file was stored 243 s after the generator stopped (caught up), and the freshness check
  looks at the worst landed-to-commit time of recent files (323.8 s), which was over threshold.

## Open items

### Should a cap on files per trigger (`maxFilesPerTrigger`, file source option: https://spark.apache.org/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html) be tested against the runaway batch sizes at 5,000 and 10,000 ev/s, and what would it show?

Measured: r5000 ran 6 batches of up to 5,795 files, with triggers growing from 20.9 s to 167.7 s; r10000 committed 3 batches of up to 8,828 files, and one trigger took 239.5 s. No run with a cap on files per trigger has been made.

**Conclusion:** worth one test, but it does not change the verdict. A cap keeps each batch, each
trigger and each transaction short, and cuts a restart's backlog into pieces; it cannot add
capacity. If the job stores fewer files a second than arrive, the queue of waiting files still
grows and latency still rises without limit. The test would show whether the runaway comes
from the cost of a batch growing faster than its size (a cap would then raise the breaking
point) or from plain lack of CPU (it would not). 5,000 ev/s is about 190 times today's volume,
so this is an open item, not a blocker; it matters most for the catch-up after a long outage
(ADR-003).

### Does the start-up backlog (minute 0-1) count against the 30 s target, and what does it mean for restarts in production?

Measured: at r400, all 5 files over 30 s landed in minute 0-1; at r2500, all 295 did. In x1, x2, x3, x3flash_r2, r1000_c and r1600_b, each step's maximum was also in minute 0-1.

**Conclusion:** it counts: Nana does not care why a number is late. At today's and flash-sale
volumes even the first minute stayed under 30 s (max 18.15 s at x1, 21.84 s at x3flash_r2), so
a restart at those volumes does not break the target. From 400 ev/s up, files landing in the
first minute waited over 30 s while the first triggers ran (5 files at r400, 295 at r2500), so
a restart at those volumes means about a minute of stale numbers. The runbook treats `STALE`
after a restart as expected while `pending` falls, and the steady-state figures are reported
next to the whole-step figures, not instead of them.

### Do the steps without host sampling (x1 to r1600) need repeating?

Measured: host CPU was sampled only for r1000_c, r1600_b, r2500, r5000, r10000 and x3flash_r3 (mean 31 to 46 % of 8 threads). Two runs were excluded for whole-machine stalls (x3flash and r1000_b) and re-run.

**Conclusion:** yes, at least x3flash_r2, and it has been: x3flash_r3 (20 Dec, host sampled)
held with steady-state p99 7.5 s and whole-step max 20.5 s, against 10.1 s and 21.8 s, on a host
where Defender was busy throughout (`evidence/load/x3flash_r3/HOST_NOTE.txt`). r1000 and r1600
were repeated with host sampling; x1 to r400 were not. Their figures cannot be shown safe by projection: r1000 shows a busier
host can roughly double the per-file cost (1.8 to 2.1 times), r1600 shows a slow start can
keep files late for minutes, and latency does not scale in step with per-file cost (it
includes the 5 s trigger wait, and a slower batch also makes the next one bigger). Until a
repeat, x1 to r400 stand as measured, on a host that was not sampled.

### What freshness can be promised to Nana at today's volume and at flash-sale volume?

Measured: at today's volume (run 4), median 3.99 s, p99 7.64 s, max 15.66 s. At flash-sale volume (158 ev/s), steady-state p99 10.1 s and whole-step max 21.84 s (x3flash_r2); 7.5 s and 20.50 s in the repeat with host load recorded (x3flash_r3).

**Conclusion:** promise "under 30 seconds, usually under 10". At today's volume, 99 files in 100
were queryable within 7.64 s (median 3.99 s, worst 15.66 s, run 4). At tripled volume with a
flash sale on top, 99 in 100 within 10.1 s once running, worst 21.84 s at start-up (x3flash_r2, host not
sampled); the repeat with host load recorded, x3flash_r3, held at 7.5 s and 20.50 s. The exceptions are a restart or an outage, which the freshness alert reports.
