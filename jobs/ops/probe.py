"""probe.py: measure landed-to-queryable from outside the job. Plain Python, run inside the
Spark container by scripts/load_step.sh (one per load step) while the job runs:
    python3 /opt/kloudkart/jobs/ops/probe.py --schema load_x3 --stream load_x3_v1 \
        --folder /opt/kloudkart/landing/load_x3 [--interval 1] [--minutes 60] [--stop-file F]

Every --interval seconds it asks PostgreSQL, as an analyst would, which files now have rows in
the tables (a file is queryable once the batch that read it has committed: its batch_files row
is written in the same transaction as its events). For each file the first time it is seen
queryable it writes one CSV row (csv module, so any file name is safe), columns:

    file_name     the file's name
    landed_at     when it landed: the file's modification time on disk
    seen_at       when the probe first saw it queryable (probe time)
    probe_s       seen_at - landed_at: the outside measure, too high by at most one interval
    committed_at  the job's commit time for that file (batch_files.committed_at)
    job_s         committed_at - batch_files.landed_at: the job's own measure
    lines         the file's line count (batch_files.lines)
    source        disk: landed_at is the file's modification time; job: the file was gone, so
                  landed_at is the job's own batch_files.landed_at instead (not an outside
                  measure). Probe CSVs written before 20 Dec have no source column; the
                  load steps never removed a file while the probe ran.

Times are UTC with a trailing Z. Stops after --minutes, or when --stop-file exists. Read-only.
"""
import argparse
import csv
import datetime as dt
import os
import sys
import time

import psycopg
from psycopg import sql

COLUMNS = ["file_name", "landed_at", "seen_at", "probe_s", "committed_at", "job_s", "lines",
           "source"]
TIME_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def from_epoch(seconds: float) -> dt.datetime:
    """Epoch seconds (a file's modification time) as an aware UTC datetime."""
    return dt.datetime.fromtimestamp(seconds, dt.timezone.utc)


def main() -> int:
    """Poll until --minutes pass or --stop-file appears, writing one CSV row per new file."""
    parser = argparse.ArgumentParser(description="Landed-to-queryable, measured from outside")
    parser.add_argument("--schema", required=True, help="schema the job writes to")
    parser.add_argument("--stream", required=True, help="the job's stream name")
    parser.add_argument("--folder", required=True,
                        help="the folder the job reads (container path); landing times from it")
    parser.add_argument("--interval", type=float, default=1.0,
                        help="seconds between polls (default 1)")
    parser.add_argument("--minutes", type=float, default=60.0,
                        help="stop after this many minutes at most (default 60)")
    parser.add_argument("--stop-file", default=None,
                        help="stop at the next poll once this file exists (load_step.sh)")
    args = parser.parse_args()
    if args.interval <= 0 or args.minutes <= 0:
        parser.error("--interval and --minutes must be more than 0")

    end = time.monotonic() + args.minutes * 60
    seen = set()
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(COLUMNS)
    sys.stdout.flush()
    with psycopg.connect(autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(args.schema)))
        while time.monotonic() < end:
            if args.stop_file and os.path.exists(args.stop_file):
                break
            poll_started = time.monotonic()
            cur.execute("""SELECT file_name, committed_at, landed_at, lines FROM batch_files
                           WHERE stream_name = %s""", (args.stream,))
            now = dt.datetime.now(dt.timezone.utc)
            for name, committed_at, job_landed_at, lines in cur.fetchall():
                if name in seen:
                    continue
                seen.add(name)
                try:
                    landed_at = from_epoch(os.stat(os.path.join(args.folder, name)).st_mtime)
                    source = "disk"
                except FileNotFoundError:
                    landed_at, source = job_landed_at, "job"
                landed_at = landed_at.astimezone(dt.timezone.utc)
                committed_at = committed_at.astimezone(dt.timezone.utc)
                writer.writerow([name, f"{landed_at:{TIME_FORMAT}}", f"{now:{TIME_FORMAT}}",
                                 f"{(now - landed_at).total_seconds():.3f}",
                                 f"{committed_at:{TIME_FORMAT}}",
                                 f"{(committed_at - job_landed_at).total_seconds():.3f}",
                                 lines, source])
                sys.stdout.flush()
            time.sleep(max(0.0, args.interval - (time.monotonic() - poll_started)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
