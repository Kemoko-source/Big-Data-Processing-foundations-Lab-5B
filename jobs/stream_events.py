"""stream_events.py: the Kloud Kart live shopper-event job (Spark Structured Streaming).

    ./scripts/submit.sh stream_events.py                       # the grader's path: LANDING_DIR
    ./scripts/submit.sh stream_events.py --folder /opt/kloudkart/landing/live --schema shopper

A streaming query, not a timed script: it watches one folder, picks up each events_*.csv as
it lands (the file source; subfolders are not read), and keeps running until stopped. Every
micro-batch is cleaned and keyed in Spark (kloudkart.transform, built-in functions only) and
written to PostgreSQL in one transaction (kloudkart.batch -> kloudkart.writer, ADR-001).

Spark's checkpoint (one folder per stream name) records which files each batch read; the
batch_ledger table records which batches committed. Restarting with the same stream name and
checkpoint resumes where the job stopped (runbook.md).
"""
import argparse
import functools
import json
import os
import sys

from pyspark.sql.streaming import StreamingQueryListener

from kloudkart.batch import handle_batch
from kloudkart.clock import log_line
from kloudkart.contract import FILE_GLOB, LINE_SCHEMA
from kloudkart.feed import file_columns
from kloudkart.session import spark_session
from kloudkart.writer import ledger_has_stream

# How often the job looks for new files. A tuning knob for the 30-second freshness target:
# measured in latency_report.md before it is changed.
TRIGGER_SECONDS = 5


class TriggerTimes(StreamingQueryListener):
    """One log line per trigger that read files, with Spark's own breakdown of where its time
    went (StreamingQueryProgress.durationMs: latestOffset = listing the folder, getBatch,
    queryPlanning, addBatch = our foreachBatch write, walCommit / commitOffsets = checkpoint
    writes, triggerExecution = the whole trigger). Spark 4.1.3 Structured Streaming guide,
    "Reporting Metrics programmatically using Asynchronous APIs". Observes only."""

    def onQueryStarted(self, event):
        """Nothing to log: the job logs its own start line."""

    def onQueryProgress(self, event):
        """Log the trigger's time breakdown when it read rows."""
        progress = event.progress
        if progress.numInputRows:
            durations = json.dumps(dict(sorted(progress.durationMs.items())),
                                   separators=(",", ":"))
            log_line(f"trigger {progress.batchId}: rows={progress.numInputRows} "
                     f"durationMs={durations}")

    def onQueryIdle(self, event):
        """Nothing to log: an idle trigger read no file."""

    def onQueryTerminated(self, event):
        """Nothing to log: main's awaitTermination returns, or raises the query's error."""


def main() -> int:
    """Start the streaming query on the folder and run until it stops."""
    parser = argparse.ArgumentParser(description="The Kloud Kart live shopper-event job.")
    parser.add_argument("--folder", default=os.environ.get("LANDING_DIR"),
                        help="the folder to watch (default: LANDING_DIR)")
    parser.add_argument("--schema", default="shopper", help="PostgreSQL schema of the tables")
    parser.add_argument("--stream-name", default=None,
                        help="names the checkpoint and the ledger rows (default: <folder>_v1)")
    parser.add_argument("--checkpoint-root", default=os.environ.get("CHECKPOINT_DIR"),
                        help="folder holding one checkpoint per stream (default: CHECKPOINT_DIR)")
    parser.add_argument("--trigger-seconds", type=float, default=TRIGGER_SECONDS,
                        help="seconds between micro-batch triggers: how often the folder is "
                             f"listed (default {TRIGGER_SECONDS:g})")
    args = parser.parse_args()
    if not args.folder:
        parser.error("no folder: give --folder or set LANDING_DIR (the compose file sets it)")
    if not args.checkpoint_root:
        parser.error("no checkpoint root: give --checkpoint-root or set CHECKPOINT_DIR "
                     "(the compose file sets it)")

    folder = args.folder.rstrip("/")
    stream = args.stream_name or f"{os.path.basename(folder) or 'landing'}_v1"
    checkpoint = f"{args.checkpoint_root.rstrip('/')}/{stream}"

    # A stream name and its checkpoint belong together. Batch ids restart at 0 with a new
    # checkpoint, so reusing a name whose checkpoint was deleted would match the old
    # ledger rows and skip new files as "already committed". Refuse: use a new name.
    if not os.path.isdir(f"{checkpoint}/offsets") and ledger_has_stream(args.schema, stream):
        log_line(f"refused: {args.schema}.batch_ledger already has stream {stream} but its "
                 f"checkpoint {checkpoint} is missing or empty. Start under a new stream name "
                 f"(runbook.md, 'Deleting a checkpoint').")
        return 2

    spark = spark_session(f"kloudkart-stream-{stream}")
    try:
        log_line(f"start: folder={folder} schema={args.schema} stream={stream} "
                 f"checkpoint={checkpoint} trigger={args.trigger_seconds:g}s "
                 f"master={spark.sparkContext.master}")
        lines = file_columns(spark.readStream.schema(LINE_SCHEMA)
                             .option("pathGlobFilter", FILE_GLOB)  # Generic File Source Options
                             .text(folder))
        spark.streams.addListener(TriggerTimes())
        query = (lines.writeStream
                 .queryName(stream)
                 .foreachBatch(functools.partial(handle_batch, schema=args.schema,
                                                 stream=stream))
                 .option("checkpointLocation", checkpoint)
                 .trigger(processingTime=f"{args.trigger_seconds:g} seconds")
                 .start())
        query.awaitTermination()
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
