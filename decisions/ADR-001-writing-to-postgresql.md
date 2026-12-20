# ADR-001: Write each micro-batch to PostgreSQL in one idempotent transaction from `foreachBatch`

- **Status:** Accepted
- **Date:** 2026-12-19 (updated 2026-12-20: restarts by the supervisor, ADR-006)
- **Decision owner:** Kemoko

## Context

PostgreSQL 16 is the analytics database and is not changing (brief). The job is a Spark
4.1.3 Structured Streaming query (`jobs/stream_events.py`) that picks up each `events_*.csv`
in the landing folder on a 5 s processing-time trigger. Every table it writes is created by
`sql/01_tables.sql`: `events`, `event_sources`, `quarantine`, `batch_files`, `batch_ledger`,
`scoreboard`.

As built (`jobs/kloudkart/writer.py`), each micro-batch is written through `foreachBatch` in one
PostgreSQL transaction, with psycopg 3.3.6 reading the connection details from the `PG*`
environment variables:

1. `COPY` the batch's prepared rows into a temporary stage table (dropped on commit);
2. `events`: `INSERT ... ON CONFLICT (event_key) DO NOTHING RETURNING` the new rows;
3. `scoreboard`: raised only from step 2's `RETURNING`;
4. `event_sources`, `quarantine`, `batch_files`: `ON CONFLICT DO NOTHING`;
5. `batch_ledger`: written last; then `COMMIT`.

Before writing, the job skips a batch whose `(stream_name, batch_id)` is already in
`batch_ledger` (`is_committed`). The job refuses to start under a stream name that has ledger
rows but no checkpoint (`stream_events.py`), because batch ids restart at 0 with a new
checkpoint.

Measured (Spark container 2 CPU / 4 GB, `local[2]`, trigger 5 s; PostgreSQL 16 container, no
limit set; host i7-10510U 4C/8T, 31.8 GiB; WSL2 VM 8 CPU / 15.5 GiB):

| measure | value | evidence |
|---|---|---|
| Tests of every quarantine reason, the re-upload, a committed batch run again, and reconciliation | 39 PASS, `# ALL PASSED` (37 on 17 Dec; two checks added on 20 Dec) | `evidence/tests/test_pipeline_20261220T161505Z.txt` |
| Run 4, today's volume (both folders on Docker volumes): `addBatch` (read, clean and write) median / p95 per 5-minute slice | 893 / 2,373 ms (0-5 min) to 742 / 1,016 ms (15-20 min) | `evidence/live4/latency_summary_live4_v1.txt` |
| Load test: PostgreSQL CPU mean, x1 to r2500 | 2 % to 21 % of one core | `evidence/load/results.md` |
| Load test: PostgreSQL CPU p95, all valid steps | 10 % (x1) to 101 % (r5000) | same |
| Every valid load step from x1 to r5000 reconciled | yes | `evidence/load/<step>/reconcile.txt` |

## Decision

- The job writes each micro-batch through `foreachBatch` in **one PostgreSQL transaction**:
  `COPY` into a stage table, `INSERT ... ON CONFLICT DO NOTHING` into the tables, the scoreboard
  raised only from the events that insert returns as new, and the ledger row last. A batch is
  stored whole or not at all, and storing it a second time changes nothing.
- Before writing, the job skips a batch already in `batch_ledger`; it refuses to start under a
  stream name whose checkpoint is gone.

## Alternatives considered

### Alternative A: Spark's JDBC writer (`DataFrame.write.jdbc`, append)

- **How it would work:** each micro-batch's rows appended to the tables with the PostgreSQL
  JDBC driver 42.7.13 (already in the image). Plain append has no `ON CONFLICT`. Not built,
  not measured.
- **Why it is attractive:** no code of ours; the driver is already in the image; it is what
  most Spark examples do.
- **Why it is rejected:** the JDBC data source offers no upsert or `ON CONFLICT` option [S2],
  so a batch Spark runs again after a restart (`foreachBatch` is at-least-once by default [S1]),
  or a re-uploaded file, inserts its rows a second time: the double counting Nana fears most.
  Each table would be a separate write, and the page promises no transaction spanning them
  [S2], so a crash between two writes could leave events stored without their scoreboard
  counts, or the reverse. The scoreboard needs "add to the existing count", which an append
  cannot express.

### Alternative B: one transaction per micro-batch through `foreachBatch` (as built)

- **How it would work:** as in the Context.
- **Why it is attractive:** events, sources, quarantine, scoreboard and ledger cannot
  disagree. Every reconcile so far shows R5 and R8 at 0, including after the drill 1
  rehearsal's `kill -9` during batch 21's `COPY` (`evidence/drill1_rehearsal/`). Duplicate
  safety is enforced by PostgreSQL's primary key, not by Spark's checkpoint, and the same
  writer serves the plain-Python poller unchanged (ADR-005). It is cheap at the volumes that
  matter: `addBatch` median 732 to 893 ms per 5-minute slice at today's volume (run 4); PostgreSQL CPU mean 2 % to
  21 % of one core up to 2,500 ev/s.
- **Its limits:** the rows pass through the driver (`toLocalIterator`) and one connection; the
  writer is our own code (`writer.py`), to maintain and test (37 checks). A large batch is one
  long transaction: at 5,000 ev/s a batch reached 5,795 files and a trigger 167.7 s
  (`latency_report.md`), holding the scoreboard's row locks for that long.

### Alternative C: one transaction per file, or per row

- **How it would work:** the same statements, committed once per file (or per row) instead
  of once per micro-batch. Not built, not measured.
- **Why it is attractive:** a smaller unit to lose and redo after a crash.
- **Why it is rejected:** it buys nothing measurable here. At today's volume (run 4) a batch
  is 1 to 4 files, median 2, and its write takes a median of 0.73 s (max 9.8 s;
  `evidence/live4/job_live4_v1.log`); the redo after a crash is already only the batch in
  flight (drill 1 rehearsal: batch 21, one file). Per file, the ledger would no longer
  describe whole batches, so a crash could leave part of a Spark batch stored and "is batch N
  stored?" would become "which files of batch N?". Per row means about 26 commits a second
  today and 2,500 at the highest load step whose steady state held (its whole-step p99 was
  33.2 s, from the start-up backlog), against one every 5 s. Not measured.

### Alternative D: write the raw tables only; build the scoreboard by a separate recount

- **How it would work:** the stream writes `events` and the audit tables; the scoreboard is
  rebuilt from `events` on a schedule (the recount rules exist in
  `sql/recount/scoreboard_minute.sql`). Not built as the main path, not measured.
- **Why it is attractive:** a simpler stream, and a scoreboard equal to a recount by
  construction; a change to the aggregation (drill 2) becomes a new query, not a change to the
  stream.
- **Why it is rejected as the main path:** the scoreboard would only be as fresh as the
  recount schedule, and each recount reads the whole day's `events`, so its cost grows through
  the day and with volume; a second process needs its own start, stop and alert. Kept as the
  proof (reconcile R8) and the repair (`scoreboard_switch.sh rebuild`, runbook section 8).

## Consequences

- **What this buys:** one commit per batch is one fact: everything Nana's numbers rest on
  moves together, and a restart, a re-run or a re-upload adds nothing (ADR-002). PostgreSQL is
  not the bottleneck: mean CPU at most 21 % of one core up to 2,500 ev/s.
- **What this costs:** our own writer code and its tests; every row passes through the
  driver and one connection; after a crash the whole batch in flight is redone, so freshness
  after a restart depends on the batch size.
- **What it costs the client if I am wrong:** a hole in the transaction boundary would count
  or lose rows silently, and Nana would see it as purchases that do not match Finance. The
  reconcile (R3 to R8) is what would catch it, which is why it runs after every incident and
  drill.
- **What would make me revisit this:** PostgreSQL CPU sustained above about half a core (its
  p95 already reached 101 % at 5,000 ev/s); batches large enough that one transaction runs for
  minutes (a cap on files per trigger, `latency_report.md` open items); a swap to a queue with
  several partitions (the writer stays, but a batch then spans partitions).

## What this survives

- **The job killed mid-batch (drill 1):** yes, rehearsed on 19 Dec. A `kill -9` during batch
  21's `COPY` left `offsets/21` without `commits/21`; PostgreSQL rolled the transaction back, so
  nothing of that file was stored; on restart Spark ran batch 21 again with the same file, and
  the reconcile ended `# RECONCILED` (`evidence/drill1_rehearsal/`).
- **A batch Spark runs twice after a restart:** yes, in two cases. A batch rolled back and run
  again is proven: the runbook test (batch 0 stopped mid-write, run again, stored once) and the
  drill 1 rehearsal (batch 21). A batch whose database commit happened but whose `commits/N`
  did not is tested (20 Dec): the test runs batch 0 again, after its commit, through the same
  function the job's `foreachBatch` calls (`handle_batch` in `jobs/kloudkart/batch.py`). It is
  skipped and the skip is logged, and events, sources, ledger and scoreboard are unchanged
  (`evidence/tests/test_pipeline_20261220T161505Z.txt`, the two "re-run of committed batch 0"
  checks). It has not happened in a live run. Even if the ledger check failed,
  `ON CONFLICT DO NOTHING` [S3] and a scoreboard raised only from the rows `RETURNING` gives back
  as inserted [S3] would still add nothing.
- **A lost checkpoint:** yes, by refusing the old stream name and re-reading under a new one:
  459 files re-read stored 0 new events and changed no scoreboard count, and the reconcile
  passed (`evidence/reconcile/test_ops_20261217T135949Z.txt`). The cost is time: the job is
  stale until the re-read is through.
- **PostgreSQL unavailable for some minutes:** the batch's write fails before its commit, so
  nothing partial is stored; the query stops and the job exits. The supervisor (ADR-006)
  restarts it up to 3 times, then gives up; the alert brings the on-call engineer, who restarts
  the job once the database answers (runbook sections 4, 5 and 11), and the batch in flight
  runs again. Drilled on 20 Dec with the database container stopped for 120 s during a supervised
  run (`evidence/drill_db_outage/`, Spark 2 CPU / 4 GB): the batch in flight was rolled back and
  stored once after the restart, the alert fired and cleared, and the run reconciled. The
  database came back in time for the supervisor's third restart, so no person was needed.

## Sources

- [S1] Spark 4.1.3, Structured Streaming Programming Guide, "ForeachBatch": at-least-once by
  default; the batch id can be used to deduplicate. https://spark.apache.org/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html
- [S2] Spark 4.1.3, JDBC To Other Databases, "Data Source Option": write options (`batchsize`,
  `isolationLevel`, `truncate`, `numPartitions`); no upsert option.
  https://spark.apache.org/docs/4.1.3/sql-data-sources-jdbc.html
- [S3] PostgreSQL 16, INSERT: `ON CONFLICT DO NOTHING` skips the row; `RETURNING` returns only
  rows actually inserted or updated. https://www.postgresql.org/docs/16/sql-insert.html
