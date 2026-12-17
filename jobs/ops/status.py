"""status.py: is the job keeping up? Plain Python (no Spark), run inside the Spark container
by scripts/job_status.sh, so it answers in about a second even while the job runs.

    python3 /opt/kloudkart/jobs/ops/status.py --schema shopper --stream live_v1 \
            --folder /opt/kloudkart/landing/live [--threshold 30]

Freshness here means the brief's measure: seconds from a file landing (its modification time,
the same time the job records as landed_at) to its rows being committed in PostgreSQL.
  - pending: files in the folder the stream has not committed yet, and how long the oldest
    has waited. A pending file older than the threshold is a breach now.
  - recent: the slowest landed-to-committed time of the files committed in the last
    --window seconds. Over the threshold is a breach that has already happened.
Prints one key=value line. Exit code 0 = FRESH, 1 = STALE, 2 = could not check.
Read-only: lists the folder and SELECTs from the tables.
"""
import argparse
import datetime as dt
import os
import sys

import psycopg
from psycopg import sql

GLOB_PREFIX, GLOB_SUFFIX = "events_", ".csv"   # contract.FILE_GLOB, without importing Spark


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--schema", required=True)
    ap.add_argument("--stream", required=True)
    ap.add_argument("--folder", required=True)
    ap.add_argument("--threshold", type=float, default=30.0, help="seconds (the brief's 30)")
    ap.add_argument("--window", type=float, default=120.0,
                    help="seconds of recent commits to look at")
    args = ap.parse_args()

    now = dt.datetime.now(dt.timezone.utc)
    on_disk = {}
    with os.scandir(args.folder) as it:
        for e in it:
            if e.is_file() and e.name.startswith(GLOB_PREFIX) and e.name.endswith(GLOB_SUFFIX):
                on_disk[e.name] = dt.datetime.fromtimestamp(e.stat().st_mtime, dt.timezone.utc)

    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(args.schema)))
        cur.execute("SELECT file_name FROM batch_files WHERE stream_name = %s", (args.stream,))
        committed = {r[0] for r in cur.fetchall()}
        cur.execute("""SELECT max(batch_id), max(committed_at) FROM batch_ledger
                       WHERE stream_name = %s""", (args.stream,))
        last_batch, last_commit = cur.fetchone()
        cur.execute("""SELECT count(*), max(extract(epoch FROM committed_at - landed_at))
                       FROM batch_files WHERE stream_name = %s
                         AND committed_at > now() - make_interval(secs => %s)""",
                    (args.stream, args.window))
        recent_files, recent_worst = cur.fetchone()

    pending = {f: t for f, t in on_disk.items() if f not in committed}
    oldest_wait = max(((now - t).total_seconds() for t in pending.values()), default=0.0)
    recent_worst = float(recent_worst) if recent_worst is not None else None
    stale = oldest_wait > args.threshold or (recent_worst or 0.0) > args.threshold
    since_commit = (now - last_commit).total_seconds() if last_commit else None

    def fmt(x):
        return "n/a" if x is None else f"{x:.1f}"

    print(f"checked_at={now:%Y-%m-%dT%H:%M:%SZ} state={'STALE' if stale else 'FRESH'} "
          f"threshold_s={args.threshold:g} schema={args.schema} stream={args.stream} "
          f"files_on_disk={len(on_disk)} committed={len(committed & on_disk.keys())} "
          f"pending={len(pending)} oldest_pending_wait_s={oldest_wait:.1f} "
          f"recent_window_s={args.window:g} recent_files={recent_files} "
          f"recent_worst_landed_to_commit_s={fmt(recent_worst)} "
          f"last_batch={last_batch if last_batch is not None else 'n/a'} "
          f"since_last_commit_s={fmt(since_commit)}", flush=True)
    return 1 if stale else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:          # the check itself failed: say so, never claim FRESH
        print(f"checked_at={dt.datetime.now(dt.timezone.utc):%Y-%m-%dT%H:%M:%SZ} state=UNKNOWN "
              f"error={type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}",
              flush=True)
        sys.exit(2)
