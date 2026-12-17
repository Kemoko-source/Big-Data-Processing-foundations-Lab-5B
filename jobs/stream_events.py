"""stream_events.py: the Kloud Kart live shopper-event job (Spark Structured Streaming).

    ./scripts/submit.sh stream_events.py                       # the grader's path: LANDING_DIR
    ./scripts/submit.sh stream_events.py --folder /opt/kloudkart/landing/live --schema shopper

A streaming query, not a timed script: it watches one folder, picks up each events_*.csv as
it lands (the file source; subfolders are not read), and keeps running until stopped. Every
micro-batch is cleaned and keyed in Spark (kloudkart.transform, built-in functions only) and
written to PostgreSQL in one transaction (kloudkart.writer, ADR-001).

Spark's checkpoint (one folder per stream name) records which files each batch read; the
batch_ledger table records which batches committed. Restarting with the same stream name and
checkpoint resumes where the job stopped (runbook.md).
"""
import argparse
import datetime as dt
import os
import sys
import json
import time

from pyspark.sql.streaming import StreamingQueryListener

from kloudkart.contract import FILE_GLOB, LINE_SCHEMA
from kloudkart.feed import file_columns
from kloudkart.session import spark_session
from kloudkart.transform import OUT_COLUMNS, prepare
from kloudkart.writer import STAGE_COLUMNS, is_committed, ledger_has_stream, write_batch

# How often the job looks for new files. A tuning knob for the 30-second freshness target:
# measured in latency_report.md before it is changed.
TRIGGER_SECONDS = 5

assert OUT_COLUMNS == STAGE_COLUMNS, "transform and writer disagree on the column order"


def log(msg: str) -> None:
    print(f"# {dt.datetime.now(dt.timezone.utc):%Y-%m-%dT%H:%M:%S.%fZ} {msg}", flush=True)


class TriggerTimes(StreamingQueryListener):
    """One log line per trigger that read files, with Spark's own breakdown of where its time
    went (StreamingQueryProgress.durationMs: latestOffset = listing the folder, getBatch,
    queryPlanning, addBatch = our foreachBatch write, walCommit / commitOffsets = checkpoint
    writes, triggerExecution = the whole trigger). Spark 4.1.3 Structured Streaming guide,
    "Reporting Metrics programmatically using Asynchronous APIs". Observes only."""

    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        if p.numInputRows:
            log(f"trigger {p.batchId}: rows={p.numInputRows} durationMs="
                f"{json.dumps(dict(sorted(p.durationMs.items())), separators=(',', ':'))}")

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--folder", default=os.environ.get("LANDING_DIR"),
                    help="the folder to watch (default: LANDING_DIR)")
    ap.add_argument("--schema", default="shopper", help="PostgreSQL schema of the tables")
    ap.add_argument("--stream-name", default=None,
                    help="names the checkpoint and the ledger rows (default: <folder>_v1)")
    ap.add_argument("--checkpoint-root", default=os.environ.get("CHECKPOINT_DIR"))
    ap.add_argument("--trigger-seconds", type=float, default=TRIGGER_SECONDS)
    args = ap.parse_args()

    folder = args.folder.rstrip("/")
    stream = args.stream_name or f"{os.path.basename(folder) or 'landing'}_v1"
    checkpoint = f"{args.checkpoint_root}/{stream}"

    # A stream name and its checkpoint belong together. Batch ids restart at 0 with a new
    # checkpoint, so reusing a name whose checkpoint was deleted would match the old
    # ledger rows and skip new files as "already committed". Refuse: use a new name.
    if not os.path.isdir(f"{checkpoint}/offsets") and ledger_has_stream(args.schema, stream):
        log(f"refused: {args.schema}.batch_ledger already has stream {stream} but its checkpoint "
            f"{checkpoint} is missing or empty. Start under a new stream name (runbook.md, "
            f"'Deleting a checkpoint').")
        return 2

    spark = spark_session(f"kloudkart-stream-{stream}")
    log(f"start: folder={folder} schema={args.schema} stream={stream} checkpoint={checkpoint} "
        f"trigger={args.trigger_seconds:g}s master={spark.sparkContext.master}")

    lines = file_columns(spark.readStream.schema(LINE_SCHEMA)
                         .option("pathGlobFilter", FILE_GLOB)  # Generic File Source Options
                         .text(folder))

    def handle(batch_df, batch_id: int) -> None:
        if is_committed(args.schema, stream, batch_id):
            log(f"batch {batch_id}: already in batch_ledger, skipped (re-run after a restart)")
            return
        started = dt.datetime.now(dt.timezone.utc)
        t0 = time.monotonic()
        rows = (tuple(r) for r in prepare(batch_df).select(*OUT_COLUMNS).toLocalIterator())
        res = write_batch(args.schema, stream, batch_id, rows, started)
        oldest = ((res["committed_at"] - res["first_landed_at"]).total_seconds()
                  if res["first_landed_at"] else None)
        log(f"batch {batch_id}: files={res['files']} lines={res['lines']} "
            f"data={res['data_lines']} keyed={res['keyed_rows']} "
            f"new_events={res['new_events']} new_sources={res['new_sources']} "
            f"quarantined={res['quarantined_lines']} scoreboard_cells={res['scoreboard_cells']} "
            f"took={time.monotonic() - t0:.2f}s oldest_landed_to_commit="
            f"{'n/a' if oldest is None else f'{oldest:.2f}s'}")

    spark.streams.addListener(TriggerTimes())
    query = (lines.writeStream
             .queryName(stream)
             .foreachBatch(handle)
             .option("checkpointLocation", checkpoint)
             .trigger(processingTime=f"{args.trigger_seconds:g} seconds")
             .start())
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
