# ADR-002: Duplicate safety: key each event on its content (K3); raise the scoreboard only from newly stored events

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Kemoko

## Context

Nana wants a plain yes or no, with a reason, on whether raw events and the scoreboard's counts
are safe against a whole-afternoon re-upload (`--replay`) and late files (brief).

The feed repeats events in three ways, and reuses ids in a fourth (`data_findings.md`,
finding 2; run 1, 31,460 full rows):

- (a) exact copies in the same file: 225 ids, 230 extra rows;
- (b) the same event under a new `event_id`, every other field equal: 137 groups, 142 extra rows;
- (b′) the same, with the event type or time written differently: 104 groups, 104 extra rows,
  all views;
- (c) one `event_id` reused for a different event: 102 ids, 204 rows.

Candidate keys, measured on run 1 (`evidence/diagnosis/key_check_run1_vs_replay.txt`, D14b–D14c):

| key | built from | rows collapsed | (c) pairs |
|---|---|---|---|
| K1 | `event_id` alone | 332: (a) | merged |
| K2 | `event_id` + session + normalised time + product + normalised event type | 230: (a) only | kept apart |
| K3 | every field except `event_id`, normalised | 476: (a) + (b) + (b′) | kept apart |

Stability across a re-upload (D14e–D14g): the replay's 229 files equal their originals line
for line; all 18,233 replayed rows get a key that already exists, under all three keys; none
adds a new key. K1 also matches 36 replayed rows to events outside the replayed files.

As built: K3 is `sha256` over the normalised fields joined with a separator, nulls replaced by
a marker (`business_key` in `jobs/kloudkart/transform.py`); it is the primary key of `events`
(`sql/01_tables.sql`), so PostgreSQL enforces uniqueness. `event_sources` records every
`(file, event_key, event_id)` that arrived. The scoreboard is raised only from the rows the
`events` insert returns as new, in the same transaction (`jobs/kloudkart/writer.py`).

Proved by running it:

| test | result | evidence |
|---|---|---|
| Re-upload during live run 1 (199 files, byte-identical to their originals; Spark 2 CPU / 4 GB, landing and checkpoints on the Windows bind mount) | events 30,887 before and after; purchases 867 and GHS 1,893,949.02 before and after; scoreboard views 25,973, cart adds 4,047, purchases 867, cells 294, unchanged; `event_sources` 31,129 to 46,843 | `evidence/replay_live/counts.txt` |
| Test suite: re-upload, scoreboard unchanged, every copy recorded | PASS (39 checks, all passed; 37 on 17 Dec) | `evidence/tests/test_pipeline_20261220T161505Z.txt` |
| Spark job and plain-Python poller on the same 459 dev files | same rows in every table, scoreboard recount included | `evidence/simpler/compare_engines_dev_feed.txt` |

Residual risk stated in `data_findings.md`: two genuine identical views in the same second would
count once under K3; the one (b) purchase is worth checking against Finance. A copy whose event
time was changed (the test run's copies) is not collapsed by any key that includes the time.

## Decision

- `events` is keyed on K3, a hash of every normalised field except `event_id`, enforced as
  PostgreSQL's primary key. The scoreboard is raised in the same transaction, and only by the
  rows that key lets in as new (`RETURNING` gives back only rows actually inserted [S2]).
- The answer for Nana: **yes, raw events and scoreboard counts are both safe against a
  re-upload and against late files.** A repeated event gets the same key, the key lets it in
  once, and only events let in move the scoreboard. Proven on a live run, not argued.

## Alternatives considered

### Alternative A: K1, `event_id` alone

- **How it would work:** `events` unique on `event_id`. Measured in D14 above.
- **Why it is attractive:** the feed's own id; the obvious choice; no normalisation needed.
- **Why it is rejected:** it keeps all 246 copies sent under a new id ((b) 142 + (b′) 104), so
  they count twice, and it merges each of the 102 reused ids, deleting 102 real events. Across
  the replay it matched 36 rows to events outside the replayed files.

### Alternative B: K2, `event_id` plus session, time, product and event type

- **How it would work:** as in the table above. Measured in D14.
- **Why it is attractive:** it keeps the 102 reused-id pairs apart and stays anchored on the
  feed's id.
- **Why it is rejected:** it collapses only the 230 exact copies; the 246 copies under a new
  id still count twice.

### Alternative C: K3, every field except `event_id` (as built)

- **How it would work:** as in the Context.
- **Why it is attractive:** the only key measured that collapses all three kinds of repeat
  (476 rows) and keeps the 102 reused-id pairs apart. Every one of the 18,233 replayed rows got
  a key that already existed, and none added a new one. PostgreSQL enforces it, so it holds
  whatever the stream does.
- **Its limits:** two genuine events identical in every field, to the second, count once (a
  double click on a view); all 104 (b′) groups are views, and the (b) groups include 1
  purchase, which Finance should confirm. The key is only as stable as the normalisation:
  changing a rule (a new event-type spelling, the time parsing) changes the keys of rows
  written afterwards, so an old file re-sent after such a change would count again. A re-send
  that changes the event time is not caught (the test-harness artifact in `data_findings.md`);
  no key that includes the time can catch it.

### Alternative D: scoreboard as a Spark streaming aggregation (`dropDuplicates` with a watermark, then a running count)

- **How it would work:** Spark keeps the seen keys and the counts in its state store and
  writes the counts out; duplicates are removed only within the watermark. Not built, not
  measured.
- **Why it is attractive:** built into Spark; no SQL of ours.
- **Why it is rejected:** Spark uses the watermark to drop old keys from its state [S1], and
  repeats here arrive late: the live re-upload run through the job landed 22 to 31 minutes after
  its originals, the replay test (key-checked only, D14) 59 to 69 minutes after, and genuine
  rows arrive up to about 30 hours late. Without a watermark, Spark keeps every key seen as
  state [S1]. Holding 30 hours of keys in a 4 GB container is a memory
  risk. This alternative was not built, so it was not measured; it would be measured before
  being adopted. The seen keys and the counts would live in the checkpoint, so a
  lost checkpoint or the drill 2 change would lose the record of what was already counted.

### Alternative E: rebuild the scoreboard from `events` each time

- **How it would work:** recount every cell from `events` (`sql/recount/scoreboard_minute.sql`)
  instead of raising counts per batch. Not built as the main path, not measured.
- **Why it is attractive:** correct by construction; no running counts to go wrong.
- **Why it is rejected as the main path:** for the scoreboard to move roughly every minute,
  the day's events would be recounted every minute, a cost that grows through the day
  (ADR-001, Alternative D). Kept as the proof (reconcile R8: 0 cells differ from a recount in
  every reconcile) and as the repair.

## Consequences

- **What this buys:** a plain yes for Nana, with evidence: a whole re-upload during a live run
  changed no event, no purchase (867, GHS 1,893,949.02) and no scoreboard count. `event_sources`
  keeps every copy, so the repeats stay visible and countable.
- **What this costs:** the normalisation rules are part of the key and cannot change casually;
  a genuine identical double click counts once; one hash per row, inside the `addBatch` times
  in ADR-001.
- **What it costs the client if I am wrong:** a key that collapsed real events would
  under-count purchases (the 1 (b) purchase is the known case); one that missed repeats would
  inflate counts. Both show in a comparison with Finance, and the copies kept in
  `event_sources` allow a recount under another key without the feed.
- **What would make me revisit this:** Finance's day totals disagreeing with ours; any change
  to the normalisation; the web team guaranteeing a unique `event_id` (then K1 would do, and
  would keep genuine double clicks apart).

## What this survives

- **A whole-afternoon re-upload:** yes, proven during live run 1: 199 byte-identical files;
  events 30,887 before and after; purchases 867 and GHS 1,893,949.02 unchanged; scoreboard
  25,973 views, 4,047 cart adds, 867 purchases unchanged; reconciled
  (`evidence/replay_live/counts.txt`, `evidence/reconcile/shopper_20261217T150840Z.txt`).
- **A file re-sent under a new name:** yes; the replay did exactly that (new sequence numbers
  and file names), and the key does not use the file name.
- **Spark re-running a batch after a restart:** yes (ADR-001). A rolled-back batch run again
  is proven (drill 1 rehearsal, reconciled). A batch already committed and run again has not
  occurred in any evidence; the ledger check that skips it rests on the code, and the key
  would refuse its rows anyway.
- **A genuine double click:** counted once if both clicks fall in the same second with every
  field equal. Accepted for views, and stated in `data_findings.md`.
- **A repeated purchase:** a second purchase at a different second, or with a different
  quantity or price, has a different key and counts; only a copy identical to the second
  counts once.

## Sources

- [S1] Spark 4.1.3, Structured Streaming Programming Guide, "Streaming Deduplication": with a
  watermark, old state is removed; without one, all past records are kept as state.
  https://spark.apache.org/docs/4.1.3/streaming/apis-on-dataframes-and-datasets.html
- [S2] PostgreSQL 16, INSERT, "ON CONFLICT Clause" and `RETURNING`.
  https://www.postgresql.org/docs/16/sql-insert.html
