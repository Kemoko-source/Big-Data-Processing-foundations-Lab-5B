"""drill_kill.py: the instructor's side of a drill 1 rehearsal: kill the streaming job WHILE it
is writing a batch. Plain Python + psycopg, run inside the Spark container (same container as
the job, so it can kill it):

    python3 /opt/kloudkart/jobs/ops/drill_kill.py --schema rehearsal --stream rehearsal_v1 [--timeout 300]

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


def utc() -> str:
    return dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def job_pids(stream: str) -> list:
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit() or int(entry) == os.getpid():
            continue
        try:
            with open(f"/proc/{entry}/cmdline", "rb") as source:
                command = source.read().replace(b"\0", b" ").decode()
        except OSError:
            continue
        if "stream_events.py" in command and f"--stream-name {stream}" in command + " ":
            pids.append(int(entry))
    return pids


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--schema", required=True)
    ap.add_argument("--stream", required=True)
    ap.add_argument("--timeout", type=float, default=300)
    args = ap.parse_args()
    pids = job_pids(args.stream)
    if not pids:
        print(f"# {utc()} no process of stream {args.stream} found", flush=True)
        return 2
    my_ip = socket.gethostbyname(socket.gethostname())
    print(f"# {utc()} watching for a write transaction from {my_ip}; job pids {pids}", flush=True)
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
                for p in job_pids(args.stream):
                    try:
                        os.kill(p, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                killed_at = utc()
                pid, xact_start, state, query = row
                print(f"# {killed_at} KILLED (SIGKILL) job pids {pids} while backend {pid} was "
                      f"in a write transaction started {xact_start:%Y-%m-%dT%H:%M:%S.%fZ} "
                      f"(state {state}); last statement: {query!r}", flush=True)
                time.sleep(2)
                cur.execute(sql.SQL("""SELECT max(batch_id), max(committed_at) FROM {}.batch_ledger
                                       WHERE stream_name = %s""").format(sql.Identifier(args.schema)),
                            (args.stream,))
                print(f"# {utc()} batch_ledger after the kill: last batch {cur.fetchone()}",
                      flush=True)
                cur.execute("""SELECT count(*) FROM pg_stat_activity
                               WHERE client_addr = %s::inet AND pid <> pg_backend_pid()""",
                            (my_ip,))
                print(f"# {utc()} job sessions left in PostgreSQL: {cur.fetchone()[0]}",
                      flush=True)
                print(f"# {utc()} job processes left: {job_pids(args.stream)}", flush=True)
                return 0
            time.sleep(0.05)
    print(f"# {utc()} no write transaction seen in {args.timeout:g} s; nothing killed", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())
