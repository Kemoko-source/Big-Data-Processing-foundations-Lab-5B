"""reconcile.py: prove, from the files on disk and the tables, that every line the job read is
accounted for exactly once, and that the scoreboard equals the raw events.

    ./scripts/reconcile.sh <schema> <stream>=<folder> [<stream>=<folder> ...]
    ./scripts/reconcile.sh test_root test_root_v1=/opt/kloudkart/landing \
                                     test_replay_v1=/opt/kloudkart/landing/replay_test

Read-only: it reads the feed (never changes it) and only SELECTs from the tables (its own
temporary table aside). Run it while the job is stopped, or pass --grace so files that landed
in the last few seconds and are not yet committed are reported as pending, not missing.

Checks, top to bottom:
  R1  disk -> batch_files   every file on disk was committed, and nothing committed has gone
  R2  partial reads         each committed file has the line count and landing time it has on
                            disk now (a file written in place, not renamed, can be read half
                            written: the generator copies about 2% of files that way)
  R3  lines -> rows         per file: data lines (plus the header of a bad_header file) =
                            event_sources copies + quarantine copies
  R4  batch_files -> ledger per stream: files, lines and data lines add up to the ledger's
  R5  rows -> ledger        per stream: keyed rows, new sources, new events and quarantined
                            lines match what the tables hold
  R6  ledger batches        batch ids run 0..n with no gap
  R7  events -> sources     every event has the source row of the file it first arrived in
  R8  scoreboard -> events  every (category, minute) count equals a recount from events
Exit code 0 only if every check passed.
"""
import argparse
import datetime as dt
import sys

import psycopg
from psycopg import sql
from pyspark.sql import functions as F

from kloudkart.contract import FILE_GLOB, LINE_SCHEMA
from kloudkart.feed import file_columns
from kloudkart.session import spark_session

FAILS = []


def say(msg: str) -> None:
    print(msg, flush=True)


def check(name: str, bad: int, detail_rows=None, ok_note: str = "") -> None:
    say(f"{'PASS' if bad == 0 else 'FAIL'}  {name}: {bad}" + (f"  ({ok_note})" if ok_note else ""))
    if bad:
        FAILS.append(name)
        for r in (detail_rows or [])[:10]:
            say(f"      {r}")


def disk_files(spark, stream: str, folder: str) -> list:
    """(stream, file, lines, landing time in microseconds) for every events_*.csv in folder,
    read the way the job reads it (Spark's text source; subfolders not read)."""
    df = file_columns(spark.read.schema(LINE_SCHEMA).text(f"{folder.rstrip('/')}/{FILE_GLOB}"))
    rows = (df.groupBy("file_name", "landed_at")
            .agg(F.count("*").alias("lines"))
            .select("file_name", "lines", F.unix_micros("landed_at").alias("landed_us"))
            .collect())
    return [(stream, r.file_name, r.lines, r.landed_us) for r in rows]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("schema")
    ap.add_argument("streams", nargs="+", metavar="STREAM=FOLDER")
    ap.add_argument("--grace", type=float, default=0.0,
                    help="seconds: files newer than this and not yet committed are pending")
    args = ap.parse_args()
    pairs = [s.split("=", 1) for s in args.streams]
    if any(len(p) != 2 for p in pairs):
        ap.error("each stream is given as NAME=FOLDER")

    spark = spark_session("kloudkart-reconcile")
    # The moment the folders are listed. A file that lands after it cannot be in the listing,
    # but the job (if running) may store it before batch_files is read below: R1b leaves such
    # files out and counts them, as R1a does with --grace (found in the drill 1 rehearsal).
    now = dt.datetime.now(dt.timezone.utc)
    disk = [row for stream, folder in pairs for row in disk_files(spark, stream, folder)]
    spark.stop()
    names = [p[0] for p in pairs]
    say(f"# schema {args.schema}; streams " + ", ".join(f"{s} <- {f}" for s, f in pairs))
    say(f"# files on disk {len(disk)}, lines on disk {sum(r[2] for r in disk)}; "
        f"grace {args.grace:g}s")

    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(args.schema)))
        cur.execute("SET TimeZone = 'UTC'")
        cur.execute("CREATE TEMP TABLE disk (stream_name text, file_name text, lines integer,"
                    " landed_us bigint)")
        with cur.copy("COPY disk FROM STDIN") as copy:
            for r in disk:
                copy.write_row(r)
        cur.execute("CREATE TEMP TABLE bf AS SELECT *, (extract(epoch FROM landed_at)"
                    " * 1000000)::bigint AS landed_us FROM batch_files"
                    " WHERE stream_name = ANY(%s)", (names,))

        def rows(q: str, params=None) -> list:
            cur.execute(q, params)
            return cur.fetchall()

        grace_us = int(args.grace * 1_000_000)
        now_us = int(now.timestamp() * 1_000_000)
        missing = rows("""SELECT d.stream_name, d.file_name, d.lines FROM disk d
                          LEFT JOIN bf b USING (stream_name, file_name)
                          WHERE b.file_name IS NULL AND d.landed_us <= %s
                          ORDER BY 1, 2""", (now_us - grace_us,))
        pending = rows("""SELECT count(*) FROM disk d LEFT JOIN bf b USING (stream_name, file_name)
                          WHERE b.file_name IS NULL AND d.landed_us > %s""",
                       (now_us - grace_us,))[0][0]
        check("R1a files on disk never committed", len(missing), missing,
              f"{pending} landed within the grace period, pending")
        gone = rows("""SELECT b.stream_name, b.file_name FROM bf b
                       LEFT JOIN disk d USING (stream_name, file_name)
                       WHERE d.file_name IS NULL AND b.landed_us <= %s ORDER BY 1, 2""",
                    (now_us,))
        after = rows("""SELECT count(*) FROM bf b LEFT JOIN disk d USING (stream_name, file_name)
                        WHERE d.file_name IS NULL AND b.landed_us > %s""", (now_us,))[0][0]
        check("R1b committed files no longer on disk", len(gone), gone,
              f"{after} landed after the folder was listed")

        short = rows("""SELECT b.stream_name, b.file_name, b.lines AS read, d.lines AS on_disk
                        FROM bf b JOIN disk d USING (stream_name, file_name)
                        WHERE b.lines <> d.lines ORDER BY 1, 2""")
        check("R2a committed files whose line count differs from disk (partial read)",
              len(short), short)
        moved = rows("""SELECT b.stream_name, b.file_name, b.landed_at,
                               to_timestamp(d.landed_us / 1e6) AS on_disk
                        FROM bf b JOIN disk d USING (stream_name, file_name)
                        WHERE b.landed_us <> d.landed_us ORDER BY 1, 2""")
        check("R2b committed files changed on disk after they were read", len(moved), moved)

        per_file = rows("""
            WITH s AS (SELECT file_name, sum(copies) AS keyed FROM event_sources
                       GROUP BY 1),
                 q AS (SELECT file_name, sum(copies) AS quarantined,
                              bool_or(reason = 'bad_header') AS bad_header
                       FROM quarantine GROUP BY 1)
            SELECT b.stream_name, b.file_name,
                   b.data_lines + CASE WHEN q.bad_header THEN b.header_lines ELSE 0 END AS expected,
                   coalesce(s.keyed, 0) AS keyed, coalesce(q.quarantined, 0) AS quarantined
            FROM bf b LEFT JOIN s USING (file_name)
                      LEFT JOIN q USING (file_name)
            WHERE b.data_lines + CASE WHEN q.bad_header THEN b.header_lines ELSE 0 END
                  <> coalesce(s.keyed, 0) + coalesce(q.quarantined, 0)
            ORDER BY 1, 2""")
        check("R3 files whose data lines != event_sources + quarantine", len(per_file), per_file)

        for stream in names:
            led = rows("""SELECT count(*), coalesce(sum(files), 0), coalesce(sum(lines), 0),
                                 coalesce(sum(data_lines), 0), coalesce(sum(keyed_rows), 0),
                                 coalesce(sum(new_sources), 0), coalesce(sum(new_events), 0),
                                 coalesce(sum(quarantined_lines), 0), coalesce(max(batch_id), -1)
                          FROM batch_ledger WHERE stream_name = %s""", (stream,))[0]
            (batches, l_files, l_lines, l_data, l_keyed, l_src, l_new, l_quar, max_id) = led
            b_files, b_lines, b_data = rows(
                """SELECT count(*), coalesce(sum(lines), 0), coalesce(sum(data_lines), 0)
                   FROM bf WHERE stream_name = %s""", (stream,))[0]
            # Rows are stored once per file, by whichever stream read the file first; a
            # stream that re-reads a folder (a new checkpoint) adds no rows, so keyed and
            # quarantined lines are matched by the stream's files, new rows by its name.
            t_keyed = rows("""SELECT coalesce(sum(copies), 0) FROM event_sources
                              WHERE file_name IN (SELECT file_name FROM bf
                                                  WHERE stream_name = %s)""", (stream,))[0][0]
            t_quar = rows("""SELECT coalesce(sum(copies), 0) FROM quarantine
                             WHERE file_name IN (SELECT file_name FROM bf
                                                 WHERE stream_name = %s)""", (stream,))[0][0]
            t_src = rows("SELECT count(*) FROM event_sources WHERE stream_name = %s",
                         (stream,))[0][0]
            t_new = rows("SELECT count(*) FROM events WHERE stream_name = %s", (stream,))[0][0]
            say(f"# {stream}: {batches} batches; ledger files {l_files}, lines {l_lines}, "
                f"data {l_data}, keyed {l_keyed}, new sources {l_src}, new events {l_new}, "
                f"quarantined {l_quar}")
            diff4 = [(k, a, b) for k, a, b in [("files", l_files, b_files),
                                               ("lines", l_lines, b_lines),
                                               ("data_lines", l_data, b_data)] if a != b]
            check(f"R4 {stream}: ledger totals that differ from batch_files", len(diff4), diff4)
            diff5 = [(k, a, b) for k, a, b in [("keyed_rows vs event_sources copies of its files", l_keyed, t_keyed),
                                               ("new_sources vs event_sources rows it stored", l_src, t_src),
                                               ("new_events vs events rows it stored", l_new, t_new),
                                               ("quarantined vs quarantine copies of its files", l_quar, t_quar)]
                     if a != b]
            check(f"R5 {stream}: ledger totals that differ from the tables", len(diff5), diff5)
            check(f"R6 {stream}: missing batch ids in 0..{max_id}", max_id + 1 - batches,
                  [(stream, "batches", batches, "max id", max_id)])

        orphans = rows("""SELECT e.event_key, e.file_name FROM events e
                          WHERE NOT EXISTS (SELECT 1 FROM event_sources s
                                            WHERE s.event_key = e.event_key
                                              AND s.file_name = e.file_name)
                          ORDER BY 1 LIMIT 10""")
        n_orph = rows("""SELECT count(*) FROM events e WHERE NOT EXISTS (
                           SELECT 1 FROM event_sources s WHERE s.event_key = e.event_key
                                                           AND s.file_name = e.file_name)""")[0][0]
        check("R7 events without the source row of their first file", n_orph, orphans)

        recount = """
            WITH r AS (SELECT coalesce(category, '(blank)') AS category,
                              date_trunc('minute', event_time) AS minute,
                              count(*) FILTER (WHERE event_type = 'view') AS views,
                              count(*) FILTER (WHERE event_type = 'cart_add') AS cart_adds,
                              count(*) FILTER (WHERE event_type = 'purchase') AS purchases
                       FROM events GROUP BY 1, 2)
            SELECT coalesce(r.category, s.category), coalesce(r.minute, s.minute),
                   r.views, s.views, r.cart_adds, s.cart_adds, r.purchases, s.purchases
            FROM r FULL JOIN scoreboard s USING (category, minute)
            WHERE r.views IS DISTINCT FROM s.views OR r.cart_adds IS DISTINCT FROM s.cart_adds
               OR r.purchases IS DISTINCT FROM s.purchases
            ORDER BY 1, 2"""
        board = rows(recount)
        totals = rows("""SELECT (SELECT count(*) FROM events),
                                (SELECT coalesce(sum(views + cart_adds + purchases), 0) FROM scoreboard),
                                (SELECT count(*) FROM events WHERE event_type = 'purchase'),
                                (SELECT coalesce(sum(purchases), 0) FROM scoreboard)""")[0]
        say(f"# events {totals[0]}, scoreboard total {totals[1]}; "
            f"purchase events {totals[2]}, scoreboard purchases {totals[3]}")
        check("R8 scoreboard cells that differ from a recount of events (recount, board)",
              len(board), board)
        conn.rollback()        # nothing to keep: the temp tables go with the session

    say(f"# {'RECONCILED' if not FAILS else f'{len(FAILS)} FAILED: ' + '; '.join(FAILS)}")
    return 0 if not FAILS else 1


if __name__ == "__main__":
    sys.exit(main())
