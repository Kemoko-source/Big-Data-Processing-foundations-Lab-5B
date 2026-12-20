"""status.py: is the job keeping up? Plain Python (no Spark), run inside the Spark container
by scripts/job_status.sh, so it answers in about a second even while the job runs.

    PYTHONPATH=/opt/kloudkart/jobs python3 /opt/kloudkart/jobs/ops/status.py \
            --schema shopper --stream live_v1 \
            --folder /opt/kloudkart/landing/live [--threshold 30] [--window 120]

Freshness here means the brief's measure: seconds from a file landing (its modification time,
the same time the job records as landed_at) to its rows being committed in PostgreSQL.
  - pending: files in the folder the stream has not committed yet, and how long the oldest
    has waited. A pending file older than the threshold is a breach now.
  - recent: the slowest landed-to-committed time of the files committed in the last
    --window seconds. Over the threshold is a breach that has already happened.
Prints one key=value line. Exit code 0 = FRESH, 1 = STALE, 2 = could not check.
Read-only: lists the folder and SELECTs from the tables. check() is the same measure as a
function; the freshness alert (jobs/ops/freshness_alert.py) calls it.
Needs PYTHONPATH=/opt/kloudkart/jobs (the callers set it) for kloudkart.feed_contract and
kloudkart.clock.
"""
import argparse
import datetime as dt
import os
import sys

import psycopg
from psycopg import sql

from kloudkart.clock import UTC, utc_now, utc_stamp
from kloudkart.feed_contract import FILE_PREFIX, FILE_SUFFIX

DEFAULT_THRESHOLD_S = 30.0     # the brief's freshness target
DEFAULT_WINDOW_S = 120.0       # recent commits looked at when no `since` is given


def check(schema: str, stream: str, folder: str, threshold: float = DEFAULT_THRESHOLD_S,
          window: float = DEFAULT_WINDOW_S, since=None, exclude=frozenset()) -> dict:
    """One freshness check. Returns the measures and state FRESH or STALE; raises if the folder
    or the database cannot be read (the caller reports that as UNKNOWN, never as FRESH).
    since: a database timestamp; when given, "recent" means files committed after it instead of
    in the last `window` seconds. exclude: file names not to count again. The alert passes the
    previous check's db_now minus a few seconds (committed_at is stamped just before COMMIT, so
    a batch can commit slightly after a check started with an earlier stamp) and the files that
    check already counted: every committed file is counted by exactly one check."""
    now = utc_now()
    on_disk = {}
    with os.scandir(folder) as entries:
        for entry in entries:
            if (entry.is_file() and entry.name.startswith(FILE_PREFIX)
                    and entry.name.endswith(FILE_SUFFIX)):
                on_disk[entry.name] = dt.datetime.fromtimestamp(entry.stat().st_mtime, UTC)

    with psycopg.connect(connect_timeout=10) as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
        cur.execute("SELECT file_name FROM batch_files WHERE stream_name = %(stream)s",
                    {"stream": stream})
        committed = {row[0] for row in cur.fetchall()}
        cur.execute("""SELECT max(batch_id), max(committed_at) FROM batch_ledger
                       WHERE stream_name = %(stream)s""", {"stream": stream})
        last_batch, last_commit = cur.fetchone()
        cur.execute("SELECT now()")
        db_now = cur.fetchone()[0]
        cur.execute("""SELECT file_name, extract(epoch FROM committed_at - landed_at)
                       FROM batch_files WHERE stream_name = %(stream)s
                         AND committed_at > coalesce(%(since)s,
                                                     now() - make_interval(secs => %(window)s))""",
                    {"stream": stream, "since": since, "window": window})
        recent = {name: float(seconds) for name, seconds in cur.fetchall()
                  if name not in exclude}
    recent_files = len(recent)
    recent_worst = max(recent.values(), default=None)

    pending = {name: landed for name, landed in on_disk.items() if name not in committed}
    oldest_wait = max(((now - landed).total_seconds() for landed in pending.values()),
                      default=0.0)
    stale = oldest_wait > threshold or (recent_worst or 0.0) > threshold
    return {
        "checked_at": now, "state": "STALE" if stale else "FRESH", "threshold_s": threshold,
        "schema": schema, "stream": stream, "files_on_disk": len(on_disk),
        "committed": len(committed & on_disk.keys()), "pending": len(pending),
        "oldest_pending_wait_s": oldest_wait, "recent_window_s": window,
        "recent_files": recent_files, "recent_worst_landed_to_commit_s": recent_worst,
        "last_batch": last_batch,
        "since_last_commit_s": (now - last_commit).total_seconds() if last_commit else None,
        "db_now": db_now, "recent_names": frozenset(recent),
    }


def seconds_or_na(value) -> str:
    """Seconds to one decimal, or n/a for None."""
    return "n/a" if value is None else f"{value:.1f}"


def line(result: dict) -> str:
    """The check as one key=value line."""
    last_batch = result["last_batch"]
    return (f"checked_at={result['checked_at']:%Y-%m-%dT%H:%M:%SZ} state={result['state']} "
            f"threshold_s={result['threshold_s']:g} schema={result['schema']} "
            f"stream={result['stream']} files_on_disk={result['files_on_disk']} "
            f"committed={result['committed']} pending={result['pending']} "
            f"oldest_pending_wait_s={result['oldest_pending_wait_s']:.1f} "
            f"recent_window_s={result['recent_window_s']:g} "
            f"recent_files={result['recent_files']} recent_worst_landed_to_commit_s="
            f"{seconds_or_na(result['recent_worst_landed_to_commit_s'])} "
            f"last_batch={last_batch if last_batch is not None else 'n/a'} "
            f"since_last_commit_s={seconds_or_na(result['since_last_commit_s'])}")


def main() -> int:
    """Run one check and print it; exit 0 FRESH, 1 STALE."""
    parser = argparse.ArgumentParser(description="Is the job keeping up? One key=value line.")
    parser.add_argument("--schema", required=True, help="schema the job writes to")
    parser.add_argument("--stream", required=True, help="the job's stream name")
    parser.add_argument("--folder", required=True, help="the folder the job reads")
    parser.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD_S,
                        help="seconds (the brief's 30)")
    parser.add_argument("--window", type=float, default=DEFAULT_WINDOW_S,
                        help="seconds of recent commits to look at")
    args = parser.parse_args()
    result = check(args.schema, args.stream, args.folder, args.threshold, args.window)
    print(line(result), flush=True)
    return 1 if result["state"] == "STALE" else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:          # the check itself failed: say so, never claim FRESH
        print(f"checked_at={utc_stamp()} state=UNKNOWN "
              f"error={type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}",
              flush=True)
        sys.exit(2)
