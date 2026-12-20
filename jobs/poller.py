"""poller.py: the simpler design, for the "Is Spark justified?" comparison. Plain Python, no
Spark.

    python3 /opt/kloudkart/jobs/poller.py --folder /opt/kloudkart/landing/p_x1 --schema p_x1 \
        --stream-name p_x1_v1 [--interval-seconds 5] [--once]

Every --interval-seconds it lists the folder, takes every events_*.csv the stream has not
stored yet (not in batch_files: no checkpoint, the database is the record), reads them, applies
the SAME rules as the Spark job (kloudkart/transform.py and normalise.py, ported line by line
to plain Python in kloudkart/plain_rules.py) and writes them with the SAME writer
(kloudkart/writer.write_batch: one transaction per batch, events ON CONFLICT DO NOTHING,
scoreboard from RETURNING, ledger last). A crash mid-batch
rolls the transaction back; the next start sees those files as not stored and reads them again.

Its log lines match the Spark job's ("start:", "batch N: ...") so the same load harness,
probe, latency summary and reconciliation measure both. The rules must give the same rows as
Spark: jobs/tests/compare_engines.py checks every event key and quarantine reason on a feed
both engines read.
"""
import argparse
import datetime as dt
import os
import sys
import time

import psycopg
from psycopg import sql

from kloudkart.clock import UTC, log_line
from kloudkart.feed_contract import FILE_PREFIX, FILE_SUFFIX
from kloudkart.plain_rules import prepare_file
from kloudkart.writer import write_batch


def stored_files(schema: str, stream: str):
    """(names of the files this stream has stored, its last batch id or -1)."""
    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
        cur.execute("SELECT file_name FROM batch_files WHERE stream_name = %(stream)s",
                    {"stream": stream})
        files = {row[0] for row in cur.fetchall()}
        cur.execute("SELECT coalesce(max(batch_id), -1) FROM batch_ledger "
                    "WHERE stream_name = %(stream)s", {"stream": stream})
        return files, cur.fetchone()[0]


def new_files(folder: str, done: set) -> list:
    """(name, path, landing time) of every events_*.csv in folder not stored yet, by name."""
    found = []
    with os.scandir(folder) as entries:
        for entry in entries:
            if (entry.is_file() and entry.name.startswith(FILE_PREFIX)
                    and entry.name.endswith(FILE_SUFFIX) and entry.name not in done):
                landed_ms = entry.stat().st_mtime_ns // 1_000_000    # Spark keeps milliseconds
                landed_at = dt.datetime.fromtimestamp(landed_ms // 1000, UTC).replace(
                    microsecond=(landed_ms % 1000) * 1000)
                found.append((entry.name, entry.path, landed_at))
    return sorted(found)


def main() -> int:
    parser = argparse.ArgumentParser(description="The plain-Python poller (no Spark).")
    parser.add_argument("--folder", default=os.environ.get("LANDING_DIR"),
                        help="the folder to watch (default: LANDING_DIR)")
    parser.add_argument("--schema", default="shopper")
    parser.add_argument("--stream-name", required=True)
    parser.add_argument("--interval-seconds", type=float, default=5.0)
    parser.add_argument("--once", action="store_true", help="one pass, then exit (tests)")
    args = parser.parse_args()
    if not args.folder:
        parser.error("no folder: give --folder or set LANDING_DIR (the compose file sets it)")
    folder = args.folder.rstrip("/")
    done, last_batch = stored_files(args.schema, args.stream_name)
    batch_id = last_batch + 1
    log_line(f"start: folder={folder} schema={args.schema} stream={args.stream_name} "
             f"interval={args.interval_seconds:g}s engine=python-poller")
    while True:
        tick = time.monotonic()
        batch_files = new_files(folder, done)
        if batch_files:
            started = dt.datetime.now(UTC)
            batch_started = time.monotonic()
            rows = (row for name, path, landed_at in batch_files
                    for row in prepare_file(path, name, landed_at))
            result = write_batch(args.schema, args.stream_name, batch_id, rows, started)
            done.update(name for name, _, _ in batch_files)
            # first_landed_at is NULL when every new file was empty (caught mid-copy)
            oldest = ((result["committed_at"] - result["first_landed_at"]).total_seconds()
                      if result["first_landed_at"] else None)
            log_line(f"batch {batch_id}: files={result['files']} lines={result['lines']} "
                     f"data={result['data_lines']} keyed={result['keyed_rows']} "
                     f"new_events={result['new_events']} new_sources={result['new_sources']} "
                     f"quarantined={result['quarantined_lines']} "
                     f"scoreboard_cells={result['scoreboard_cells']} "
                     f"took={time.monotonic() - batch_started:.2f}s oldest_landed_to_commit="
                     f"{'n/a' if oldest is None else f'{oldest:.2f}s'}")
            batch_id += 1
        if args.once:
            return 0
        time.sleep(max(0.0, args.interval_seconds - (time.monotonic() - tick)))


if __name__ == "__main__":
    sys.exit(main())
