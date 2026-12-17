"""probe.py: measure landed-to-queryable from outside the job. Plain Python, run inside the
Spark container by scripts/probe.sh while the job runs.

Every --interval seconds it lists the folder and asks PostgreSQL, as an analyst would, which
files now have rows in the tables (a file is queryable once the batch that read it has
committed: its batch_files row is written in the same transaction as its events). For each
file the first time it is seen queryable it prints one CSV line:

    file_name, landed_at, seen_at, probe_s, committed_at, job_s, rows_lines
      landed_at    the file's modification time (when it landed)
      seen_at      when the probe first saw it queryable (probe time)
      probe_s      seen_at - landed_at: the outside measure, too high by at most one interval
      committed_at the job's commit time for that file (batch_files.committed_at)
      job_s        committed_at - landed_at: the job's own measure

Stops after --minutes, or when the file named by --stop-file exists. Read-only.
"""
import argparse
import datetime as dt
import os
import sys
import time

import psycopg
from psycopg import sql


def utc(ts: float) -> dt.datetime:
    return dt.datetime.fromtimestamp(ts, dt.timezone.utc)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--schema", required=True)
    ap.add_argument("--stream", required=True)
    ap.add_argument("--folder", required=True)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--minutes", type=float, default=60.0)
    ap.add_argument("--stop-file", default=None)
    args = ap.parse_args()

    end = time.monotonic() + args.minutes * 60
    seen = set()
    print("file_name,landed_at,seen_at,probe_s,committed_at,job_s,lines", flush=True)
    with psycopg.connect(autocommit=True) as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(args.schema)))
        while time.monotonic() < end:
            if args.stop_file and os.path.exists(args.stop_file):
                break
            t0 = time.monotonic()
            cur.execute("""SELECT file_name, committed_at, landed_at, lines FROM batch_files
                           WHERE stream_name = %s""", (args.stream,))
            now = dt.datetime.now(dt.timezone.utc)
            for name, committed_at, landed_at, lines in cur.fetchall():
                if name in seen:
                    continue
                seen.add(name)
                try:
                    mtime = utc(os.stat(os.path.join(args.folder, name)).st_mtime)
                except FileNotFoundError:
                    mtime = landed_at
                print(f"{name},{mtime:%Y-%m-%dT%H:%M:%S.%fZ},{now:%Y-%m-%dT%H:%M:%S.%fZ},"
                      f"{(now - mtime).total_seconds():.3f},"
                      f"{committed_at:%Y-%m-%dT%H:%M:%S.%fZ},"
                      f"{(committed_at - landed_at).total_seconds():.3f},{lines}", flush=True)
            time.sleep(max(0.0, args.interval - (time.monotonic() - t0)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
