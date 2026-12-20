# ADR-003: Late data: no cut-off; every row counts in its own event minute, whenever it arrives

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Kemoko

## Context

The brief asks for late data handled per a defended threshold, for duplicate safety against
files arriving later than their events suggest, and for a day's purchases to match Finance
exactly.

How late rows arrive in normal run 1 (landing time minus event time;
`evidence/diagnosis/normal_run_1_seq062-461.txt`, D05e; `data_findings.md`, finding 4):

| lateness | rows | files |
|---|---|---|
| 0–30 s | 29,909 | 399 |
| 30 s–5 min | 496 | 257 |
| 5 min–1 h | 835 | 335 |
| 1 h–1 day | 103 | 83 |
| over 1 day (latest about 30 hours) | 28 | 28 |

- 2 purchases on 17 Dec's files are dated 16 Dec (GHS 2,742.23) (D11).
- A cut-off 30 s after the event would leave out 1,462 rows (4.7 % of the 31,371 timed rows); a cut-off at 1 hour
  would leave out 131 rows, including those 2 purchases (`data_findings.md`, finding 4).
- A re-uploaded file is late to the job. The live re-upload, run through the job, landed 22 to
  31 minutes after its originals (`evidence/feed/replay_live_1.log`: first file 14:35:26Z to
  15:06:34Z, last 14:45:22Z to 15:07:54Z); the replay test, key-checked only, 59 to 69 minutes
  after (`data_findings.md`, "Could not verify").

As built: the job applies no lateness limit and no watermark (no `withWatermark` in `jobs/`).
Every usable row is stored in `events` whenever it arrives, and it raises the scoreboard cell
of its own event minute in the same transaction (`jobs/kloudkart/writer.py`). A late row
already stored (a re-upload) raises nothing, because the scoreboard is raised only from new
`events` rows (ADR-002). The scoreboard can be rebuilt from `events`
(`sql/recount/scoreboard_minute.sql`, `runbook.md`).

## Decision

- No lateness threshold for raw events or for the scoreboard, and no watermark: every usable
  row is stored, and it raises the scoreboard cell of its own event minute whenever it arrives.
  Duplicate safety comes from the key (ADR-002), not from a time limit.
- The threshold that matters is when a day is final: compare a day's purchases with Finance no
  earlier than 2 days after the day ends, because the latest row seen arrived about 30 hours
  late.

## Alternatives considered

### Alternative A: no limit; every row counts in its event minute whenever it arrives (as built)

- **How it would work:** as in the Context.
- **Why it is attractive:** a day's purchases include every purchase that reaches us,
  including the 2 dated 16 Dec in 17 Dec's files (GHS 2,742.23); that is what lets a day match
  Finance. Spark keeps no state, so nothing grows with lateness, and a late re-upload raises
  nothing (ADR-002).
- **Its limits:** a minute is never closed: 1,462 rows (4.7 %) arrive more than 30 s late and
  change a minute Nana may already have read, almost all within the hour (131 rows are over an
  hour late). An event time far in the past is accepted if it parses; impossible dates go to
  quarantine, but a wrong yet valid date would raise an old cell.

### Alternative B: a Spark watermark on event time, dropping rows later than the threshold

- **How it would work:** `withWatermark` on the event time with a delay such as 30 s or
  1 hour; rows later than the watermark are left out of the aggregation. Not built, not
  measured.
- **Why it is attractive:** Spark's standard tool; bounded state; each minute becomes final.
- **Why it is rejected:** rows later than the watermark are dropped from the aggregation,
  though the guide does not guarantee exactly which [S1]; a 30 s watermark drops 1,462 rows (4.7 %); a 1-hour one drops 131,
  including the 2 purchases dated 16 Dec, so 16 Dec could never match Finance. Unless they were
  also stored raw, the dropped rows would be lost to every figure.

### Alternative C: store every row, but close each scoreboard minute after a threshold

- **How it would work:** raw `events` keep every row; scoreboard cells older than the
  threshold stop changing, and rows later than that are counted only by a recount from
  `events`. Not built, not measured.
- **Why it is attractive:** minute cells stop moving after the threshold, while raw events
  keep everything.
- **Why it is rejected for now:** the scoreboard and a recount of `events` would then disagree
  by design, so reconcile R8 could no longer prove the scoreboard, and the same numbers would
  have two paths. Nana asked for counts she can trust, not frozen ones. Worth revisiting if her
  team finds moving minutes confusing.

## Consequences

- **What this buys:** no purchase is dropped for being late; the scoreboard always equals a
  recount of `events`; nothing to tune.
- **What this costs:** the last hour's cells can still rise a little after they are first
  read; a day's total is not final until about 2 days later.
- **What it costs the client if I am wrong:** if late rows are not genuine (a faulty clock),
  they raise old cells and a day's total. They stay in `events` with their source file and
  landing time, so they can be found and left out of a recount.
- **What would make me revisit this:** rows arriving more than 2 days late; Nana needing
  minutes that never move once a promotion ends (Alternative C); a need for Spark-side state
  such as windowed joins, which this design avoids.

## What this survives

- **A file that lands a day late:** by design its rows are stored and counted in their own
  day and minute (no watermark, nothing expires). Tested only up to about half an hour late:
  files held back by a 33-minute outage (`evidence/alert/20261219T185918Z/`, reconciled) and
  the re-upload below. A day-late file has not been run. The day's total changes, which is why
  a day is compared with Finance only after 2 days.
- **A whole-afternoon re-upload hours later:** proven for a re-upload 22 to 31 minutes late,
  not for one hours late. The live re-upload, run through the job, landed 22 to 31 minutes after
  its originals (14:35:26 to 15:06:34Z for the first file) and changed nothing (ADR-002). The
  replay test, 59 to 69 minutes late, was only key-checked (D14): every row's key already
  existed. Nothing in the design depends on how late the copy is (no time limit, no state that
  expires), but a re-upload hours late has not been run through the job.
- **A day's purchases compared with Finance:** every stored purchase counts in its event day
  (minutes are cut in UTC, which is Ghana time). Purchase-like rows left in quarantine
  (undatable, bad quantity or price) are listed separately for Finance (`data_findings.md`,
  findings 5 and 8).
- **An outage longer than 30 hours:** not tested; the longest outage run was 33 minutes
  (above). By design the files wait in the folder, the job reads them all on restart, and
  every row counts in its own minute. The catch-up is one large first batch, like the load
  test's start-up backlog, so the alert stays on until it is through; its length after a long
  outage has not been measured.

## Sources

- [S1] Spark 4.1.3, Structured Streaming Programming Guide, "Handling Late Data and
  Watermarking": data later than the threshold starts getting dropped; data later than the
  threshold is not guaranteed to be dropped.
  https://spark.apache.org/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html
