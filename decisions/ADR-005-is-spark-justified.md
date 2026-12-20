# ADR-005: Is Spark justified at this volume? No: a plain poller meets the targets as far as Spark does on the same 2 CPUs

- **Status:** Accepted
- **Date:** 2026-12-19 (updated 2026-12-20: x3flash_r3)
- **Decision owner:** Kemoko

## Context

The brief asks for a verdict argued from the load test, not from reputation: what a simpler
design would need at today's volume and at tripling, what Spark buys and costs here, and the
volume at which the answer flips. Nana wants ordinary hardware and no cloud budget.

Today's volume: the default feed delivered 31,538 rows in 1,199 s, about 26.3 events/s
(`evidence/feed/normal_run_1.log`, `latency_report.md`).

The simpler design, as built: `jobs/poller.py`, plain Python, no Spark. Every 5 s it lists the
folder, reads every file not yet in `batch_files` (the database is its record, no checkpoint),
applies the same rules ported line by line, and writes with the same writer
(`jobs/kloudkart/writer.py`). On the same 459 dev files it produced the same rows as the Spark
job in every table, scoreboard recount included (`evidence/simpler/compare_engines_dev_feed.txt`).

Machine for every step: both engines in the Spark container, 2 CPU / 4 GB (cgroup), 5 s
interval (Spark: `local[2]`, trigger 5 s); landing and checkpoints on Docker volumes; generator
in its own container; PostgreSQL 16 (no limit); host i7-10510U 4C/8T, 31.8 GiB; WSL2 VM
8 CPU / 15.5 GiB. 5-minute steps; probe seconds (`evidence/load/results.md`, `<step>/meta.txt`).

Steady state (files landed 2 minutes or more after the generator started), p99 / max, and
files over 30 s:

| rate asked (ev/s) | Spark | poller, every 5 s |
|---|---|---|
| 26 (today) | x1: 6.8 / 6.8 s, 0 | p5_x1: 5.5 / 5.5 s, 0 |
| 79 (3x) | x3: 6.9 / 7.5 s, 0 | p5_x3: 5.4 / 5.5 s, 0 |
| 158 (3x + flash) | x3flash_r2: 10.1 / 10.5 s, 0; repeat x3flash_r3 (host sampled): 7.5 / 7.5 s, 0 | p5_x3flash: 5.5 / 5.5 s, 0 |
| 400 | r400: 8.2 / 9.1 s, 0 | p5_r400: 5.4 / 5.5 s, 0 |
| 1,000 | r1000: 25.0 / 26.9 s, 0; r1000_c: 7.9 / 8.8 s, 0 | p5_r1000_b: 7.3 / 7.7 s, 0 (busy host, H1) |
| 1,600 | r1600: 31.3 / 33.2 s, 63; r1600_b: 9.6 / 10.6 s, 0 | not run |
| 2,500 | r2500: 10.7 / 11.3 s, 0 | p5_r2500: 9.6 / 9.9 s, 0 (busy host, H1) |
| 5,000 | r5000: 324.8 / 326.5 s, 11,238 | p5_r5000: 255.3 / 257.1 s, 11,367 (busy host, H1); p5_r5000_b: 48.8 / 50.7 s, 4,050 (busy host, H2) |
| 10,000 | r10000: no file after minute 2 committed; did not catch up in 600 s | not run |

Resources (mean / p95 / max CPU in % of one core, limit 200 %; memory max):

| rate | Spark CPU | Spark memory | poller CPU | poller memory |
|---|---|---|---|---|
| 26 | 39 / 185 / 200 | 1.097 GiB | 1 / 5 / 20 | 123.9 MiB |
| 79 | 38 / 164 / 202 | 1.368 GiB | 1 / 6 / 7 | 170.9 MiB |
| 158 (flash) | 83 / 186 / 201 | 1.27 GiB | 2 / 8 / 28 | 171.8 MiB |
| 2,500 | 135 / 195 / 201 | 1.532 GiB | 34 / 103 / 110 | 182.1 MiB |
| 5,000 | 146 / 197 / 212 | 2.215 GiB | 59 / 111 / 116 (p5_r5000) | 186.3 MiB |

Other facts:

- Polling every 60 s at today's volume (p60_x1): steady-state p99 58.8 s, 30 of 61 files over
  30 s.
- Host load (the two engines did not run on equally quiet hosts):
  - H1: p5_r1000_b, p5_r2500 and p5_r5000 ran with Windows CPU medians of 69 %, 77 % and 85 %
    of 8 threads, against 37 % for Spark's r2500; Defender (MsMpEng) was seen at 378 % of one
    core just after these steps, so it is the likely cause, not a measured one
    (`evidence/load/p5_r2500/HOST_NOTE.txt`, the same note in each of the three steps).
  - H2: p5_r5000_b was re-run with the laptop on its charger and OneDrive paused, but the host
    was still not quiet: Windows CPU mean 53 % (max 100 %) in `security_cpu.csv` (the Defender
    sampler, 75 samples about every 6 s, 18:26:51Z-18:34:52Z), and 56 % of 8 threads in
    `host_load.csv` (the load-step sampler that `evidence/load/results.md` reports, over the
    generator's run); Defender MsMpEng mean 50 % and max 195 % of one core, MsSense mean 55 %
    (`evidence/load/p5_r5000_b/HOST_NOTE.txt`, `security_cpu.csv`). Its batches started growing in the same 20 s as a Defender spike; a
    coincidence in time, not a measured cause.
  - Spark's r2500, r5000 and r10000 had Windows CPU means of 40 % to 46 %, and its repeats
    r1000_c and r1600_b 31 % and 40 %, and x3flash_r3 39 % (Defender busy throughout,
    `evidence/load/x3flash_r3/HOST_NOTE.txt`); Spark's other steps from x1 to r1600 have no
    host sampling. The poller's
    p5_x1 to p5_r400 had means of 19 % to 21 % (`evidence/load/results.md`).
- p5_r1000 is excluded (host standby, `evidence/load/invalid/p5_r1000_host_standby/`).
- Whole-step figures (start-up included) are in `evidence/load/results.md`; the Spark job's
  start-up backlog put files over 30 s at r400 and r2500 (`latency_report.md`).
- 05A evidence (4 CPU / 6 GB, a different machine setup and a batch job): Lab 05A's
  `decisions/ADR-001-distributed-processing.md` (in the Lab 05A submission, not this repository) on when a single-machine job is enough.

## Decision

- **Not on volume.** At today's 26 ev/s, at tripling (79) and at tripling with a flash sale on
  top (158), the plain-Python poller met the 30 s target with a steady-state p99 of 5.4 to
  5.5 s, using 1 % to 2 % of a core on average and under 172 MiB. The Spark job met it too, at
  6.8 to 10.1 s, using 38 % to 83 % of a core and 1.1 to 1.4 GiB. Both held in steady state
  to 2,500 ev/s (Spark's first minute at 2,500 went over 30 s) and both failed at 5,000 ev/s,
  in the same 2 CPU / 4 GB container but not on equally quiet hosts: the poller's steps from
  1,000 ev/s up ran on a busy host (H1, H2), so its 5,000 ev/s failure is not a clean measure
  of the poller alone.
- **Where it flips:** on volume, only beyond what one 2-CPU machine sustains. For Spark that is
  between 2,500 and 5,000 ev/s (about 95 to 190 times today, 16 to 32 times tripling with a
  flash sale); for the poller it is at least 2,500 ev/s, the highest rate it held, measured on a
  busy host. Past that the work must spread over several machines. Earlier, for reasons other than
  volume: a queue with several partitions, or joins and windows over large state.
- **For the trial,** the Spark job stays the production job: it is the one drilled, alerted
  and documented. Moving to the poller is the recommended next step once it has passed the
  same drills.

## Alternatives considered

### Alternative A: the Spark Structured Streaming job (as built)

- **How it would work:** `jobs/stream_events.py`, measured above.
- **What it buys:** a file source that records what it has read in a checkpoint; the same
  code reads a Kafka topic with a change of source (the stretch swap); the option to spread
  over more machines if volume ever needs it.
- **What it costs:** at today's volume, 39 % of a core on average with bursts to the full
  200 %, and 1.1 GiB, to do what the poller does with 1 % and 124 MiB; a JVM; a checkpoint to
  look after (drill 2, ADR-004); a slow start (first triggers up to 49.4 s under load). It was
  not faster: its steady-state p99 was above the poller's at every rate run on both.

### Alternative B: the plain-Python poller, every 5 s

- **How it would work:** `jobs/poller.py`, measured above.
- **Why it is attractive:** the same rules and writer, so the same tables (identical on the
  dev feed) and the same duplicate safety; no checkpoint (the database is its record), so
  nothing to lose or to break with a change; lower latency at every step to 2,500 ev/s, including the three steps that ran on a busier
  host than Spark's.
- **Where it stops:** it failed at 5,000 ev/s in both runs, best steady-state p99 48.8 s with
  4,050 files over 30 s (p5_r5000_b). Both runs had a busy host (H1, H2), so its limit on a
  quiet host is somewhere at or above 2,500 ev/s and has not been measured. It is one process
  on one machine; past that it would
  need splitting by hand. Out of scope for this comparison: the poller was compared with the
  Spark job row for row and under load, but the drills (the drill 1 kill, the live re-upload)
  were run on the Spark job only. Choosing the poller would mean running those drills on it
  first.

### Alternative C: the poller, every 60 s

- **How it would work:** the same poller with `--interval-seconds 60`. Measured: p60_x1.
- **Why it is attractive:** the developer's proposal; the least work.
- **Why it is rejected:** it cannot meet 30 s by design, since a file can wait up to a minute
  just to be seen. Measured at today's volume: steady-state p99 58.8 s, 30 of 61 files over
  30 s.

## Consequences

- **What this buys:** an honest answer for Nana: the ordinary hardware she has is more than
  enough, with headroom of about 95 times today's volume; nothing she needs calls for Spark.
- **What this costs:** keeping Spark for the trial costs about a gigabyte of memory and
  about 40 % of a core (39 % measured, above) on hardware she already has, and more moving parts; no cloud money. Moving to
  the poller costs a re-run of both drills and a revision of the runbook.
- **What it costs the client if I am wrong:** if volume grows far faster than expected, both
  designs have about 95 times today's volume in hand on this machine, so there is time to see
  it coming; the rules, the key and the writer do not change between engines, so a move either
  way is not a rewrite.
- **What would make me revisit this:** sustained volume above about 1,000 ev/s (about 40 times
  today, under half the measured limit), a move to a queue with several partitions, or
  aggregations that need Spark's state. The answer flips on volume between 2,500 and 5,000
  ev/s on 2 CPUs.

## What this survives

- **Tripling:** yes, both: steady-state p99 6.9 s (Spark) and 5.4 s (poller) at 79 ev/s.
- **A flash sale on top of tripling:** yes, both: 10.1 s and 5.5 s at 158 ev/s, 0 files over
  30 s (Spark's repeat with host load recorded, x3flash_r3: 7.5 s).
- **The break between 2,500 and 5,000 ev/s:** neither engine survived 5,000 ev/s on 2 CPUs:
  Spark's batches grew to 5,795 files and its steady-state p99 to 324.8 s (host 44 % busy); the
  poller reached 48.8 s at best, on a host where Defender ran up to 195 % of one core (H2), so
  the poller's figure may understate it. The generator achieved its target rate at every valid step, so the
  limit is the job, not the feed. That is about 190 times today's volume.
- **The stretch swap to a queue:** Spark reads a topic with a change of source and keeps its
  position itself, in its checkpoint, not in the broker's consumer group: the Kafka source
  commits no offsets to Kafka and a restarted query resumes where it left off [S2], from the
  progress saved in the checkpoint [S1]; the poller would need a Kafka consumer written by hand, with its
  offsets stored alongside each batch. This is the strongest reason, other than volume, to keep
  Spark. The swap has not been built.

## Sources

- [S1] Spark 4.1.3, Structured Streaming Programming Guide, "Recovering from Failures with
  Checkpointing": progress information is saved to the checkpoint location.
  https://spark.apache.org/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html
- [S2] Spark 4.1.3, Structured Streaming + Kafka Integration Guide, "Kafka Specific
  Configurations": the Kafka source does not commit offsets (`enable.auto.commit`); Structured
  Streaming manages the offsets it consumes; resuming picks up where the query left off.
  https://spark.apache.org/docs/4.1.3/streaming/structured-streaming-kafka-integration.html
