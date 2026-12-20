"""drill_kill.py: the instructor's side of a drill 1 rehearsal: kill the streaming job WHILE it
is writing a batch. Plain Python + psycopg, run inside the Spark container (same container as
the job, so it can kill it):

    python3 /opt/kloudkart/jobs/ops/drill_kill.py --schema rehearsal --stream rehearsal_v1 \
        [--timeout 300]

Polls pg_stat_activity every 50 ms for a session from this container (the job's, not this
script's own) that is inside a transaction which has written something (backend_xid set: the
batch's COPY / INSERT has started). Then sends SIGKILL to every process of the job (the Spark
JVM and its Python driver: command lines containing stream_events.py and --stream-name N).
Prints, in UTC, what the transaction was doing when the job was killed, and the ledger's last
batch at that moment. Not part of the pipeline; used only to rehearse the drill.
"""
import argparse
import datetime as dt
import os
import signal
import socket
import sys
import time

import psycopg
from psycopg import sql


AFTER_KILL_S = 2       # let PostgreSQL notice the dropped connection before looking
POLL_S = 0.05          # how often pg_stat_activity is read while waiting for a write


# Run as a script inside the Spark container, so it keeps this one helper instead of
# importing kloudkart.clock.
def utc_stamp_micro() -> str:
    """Now, as 2026-12-20T12:00:00.123456Z."""
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def job_pids(stream: str) -> list:
    """Pids of the streaming job of exactly this stream in this container: the command line's
    argument after --stream-name must equal the stream (live_v1 never matches live_v1_x)."""
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit() or int(entry) == os.getpid():
            continue
        try:
            with open(f"/proc/{entry}/cmdline", "rb") as source:
                argv = source.read().decode(errors="replace").split("\0")
        except OSError:
            continue
        is_job = any(arg.endswith("stream_events.py") for arg in argv)
        names = [argv[i + 1] for i, arg in enumerate(argv[:-1]) if arg == "--stream-name"]
        if is_job and stream in names:
            pids.append(int(entry))
    return pids


def main() -> int:
    parser = argparse.ArgumentParser(description="Kill the job mid-write (drill 1).")
    parser.add_argument("--schema", required=True, help="schema the job writes to")
    parser.add_argument("--stream", required=True, help="the job's stream name (exact match)")
    parser.add_argument("--timeout", type=float, default=300,
                        help="seconds to wait for a write transaction")
    args = parser.parse_args()
    pids = job_pids(args.stream)
    if not pids:
        print(f"# {utc_stamp_micro()} no process of stream {args.stream} found", flush=True)
        return 2
    my_ip = socket.gethostbyname(socket.gethostname())
    print(f"# {utc_stamp_micro()} watching for a write transaction from {my_ip}; "
          f"job pids {pids}", flush=True)
    deadline = time.monotonic() + args.timeout
    with psycopg.connect(autocommit=True) as conn:
        cur = conn.cursor()
        while time.monotonic() < deadline:
            cur.execute("""SELECT pid, xact_start, state, left(query, 120)
                           FROM pg_stat_activity
                           WHERE client_addr = %s::inet AND pid <> pg_backend_pid()
                             AND backend_xid IS NOT NULL""", (my_ip,))
            row = cur.fetchone()
            if row:
                killed = []
                for job_pid in job_pids(args.stream):
                    try:
                        os.kill(job_pid, signal.SIGKILL)
                        killed.append(job_pid)
                    except ProcessLookupError:
                        pass
                killed_at = utc_stamp_micro()
                pid, xact_start, state, query = row
                print(f"# {killed_at} KILLED (SIGKILL) job pids {killed} while backend {pid} was "
                      f"in a write transaction started {xact_start:%Y-%m-%dT%H:%M:%S.%fZ} "
                      f"(state {state}); last statement: {query!r}", flush=True)
                time.sleep(AFTER_KILL_S)
                cur.execute(sql.SQL("""SELECT max(batch_id), max(committed_at)
                                       FROM {}.batch_ledger WHERE stream_name = %(stream)s""")
                            .format(sql.Identifier(args.schema)), {"stream": args.stream})
                print(f"# {utc_stamp_micro()} batch_ledger after the kill: "
                      f"last batch {cur.fetchone()}",
                      flush=True)
                cur.execute("""SELECT count(*) FROM pg_stat_activity
                               WHERE client_addr = %s::inet AND pid <> pg_backend_pid()""",
                            (my_ip,))
                print(f"# {utc_stamp_micro()} job sessions left in PostgreSQL: {cur.fetchone()[0]}",
                      flush=True)
                print(f"# {utc_stamp_micro()} job processes left: {job_pids(args.stream)}",
                      flush=True)
                return 0
            time.sleep(POLL_S)
    print(f"# {utc_stamp_micro()} no write transaction seen in {args.timeout:g} s; "
          "nothing killed", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())
