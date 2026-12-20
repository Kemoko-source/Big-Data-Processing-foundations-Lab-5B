"""reconcile.py: prove, from the files on disk and the tables, that every line the job read is
accounted for exactly once, and that the scoreboard equals the raw events.

    ./scripts/reconcile.sh <schema> <stream>=<folder> [<stream>=<folder> ...] [--grace S]
    ./scripts/reconcile.sh test_root test_root_v1=/opt/kloudkart/landing \
                                     test_replay_v1=/opt/kloudkart/landing/replay_test

Read-only: it reads the feed (never changes it) and only SELECTs from the tables (its own
temporary table aside). Run it while the job is stopped, or pass --grace so files that landed
in the last few seconds and are not yet committed are reported as pending, not missing.

Checks, top to bottom:
  R1  disk -> batch_files   every file on disk was committed, and nothing committed has gone
  R2  partial reads         each committed file has the line count and landing time it has on
                            disk now (a file written in place, not renamed, can be read half
                            written: the generator copies about 2% of files that way);
                            R2c a file name that is on disk in two folders with different
                            line counts (the tables key rows by file name, so R3 needs one
                            file per name)
  R3  lines -> rows         per file: data lines (plus the header of a bad_header file) =
                            event_sources copies + quarantine copies
  R4  batch_files -> ledger per stream: files, lines and data lines add up to the ledger's
  R5  rows -> ledger        per stream: keyed rows, new sources, new events and quarantined
                            lines match what the tables hold
  R6  ledger batches        batch ids run 0..n with no gap
  R7  events -> sources     every event has the source row of the file it first arrived in
  R8  scoreboard -> events  every (category, minute) count equals a recount from events
                            (kloudkart/recount.py, the same query as sql/recount/)
Exit code 0 only if every check passed.
SQL style: every query is a fixed text with named parameters (%(name)s); an identifier (the
schema, a table) is composed with psycopg.sql, never formatted into the text.
"""
import argparse
import glob
import os
import sys
from typing import NamedTuple

import psycopg
from psycopg import sql
from pyspark.sql import functions as F

from kloudkart.clock import utc_now
from kloudkart.contract import FILE_GLOB, LINE_SCHEMA
from kloudkart.feed import file_columns
from kloudkart.recount import SCOREBOARD_RECOUNT
from kloudkart.session import spark_session

DETAIL_ROWS = 10            # failing rows printed per check at most


class DiskFile(NamedTuple):
    """One events_*.csv as listed on disk, for one stream."""
    stream_name: str
    file_name: str
    lines: int
    landed_us: int          # landing (modification) time, microseconds since the epoch


def say(msg: str) -> None:
    """Print one line of the report at once (the shell script tees it to a file)."""
    print(msg, flush=True)


class Checks:
    """Prints one PASS or FAIL line per check and remembers the names of the failed ones."""

    def __init__(self):
        """No check run yet."""
        self.failed = []

    def check(self, name: str, bad: int, detail_rows=None, ok_note: str = "") -> None:
        """PASS when bad is 0, else FAIL with up to DETAIL_ROWS of detail_rows."""
        say(f"{'PASS' if bad == 0 else 'FAIL'}  {name}: {bad}"
            + (f"  ({ok_note})" if ok_note else ""))
        if bad:
            self.failed.append(name)
            for row in (detail_rows or [])[:DETAIL_ROWS]:
                say(f"      {row}")


def fetch(cur, query, params=None) -> list:
    """Run one query (text or psycopg.sql) with named parameters; all its rows."""
    cur.execute(query, params)
    return cur.fetchall()


def disk_files(spark, stream: str, folder: str) -> list:
    """A DiskFile for every events_*.csv in folder, read the way the job reads it (Spark's
    text source; subfolders not read). An existing folder with no such file yet gives no rows
    (Spark would raise PATH_NOT_FOUND on the empty pattern)."""
    if not glob.glob(os.path.join(folder, FILE_GLOB)):
        return []
    df = file_columns(spark.read.schema(LINE_SCHEMA).text(f"{folder.rstrip('/')}/{FILE_GLOB}"))
    rows = (df.groupBy("file_name", "landed_at")
            .agg(F.count("*").alias("lines"))
            .select("file_name", "lines", F.unix_micros("landed_at").alias("landed_us"))
            .collect())
    return [DiskFile(stream, row.file_name, row.lines, row.landed_us) for row in rows]


def load_temp_tables(cur, schema: str, disk: list, streams: list) -> None:
    """disk: the files as listed now; bf: batch_files of the streams, with landing time in us."""
    cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
    cur.execute("SET TimeZone = 'UTC'")
    cur.execute("CREATE TEMP TABLE disk (stream_name text, file_name text, lines integer,"
                " landed_us bigint)")
    with cur.copy("COPY disk FROM STDIN") as copy:
        for row in disk:
            copy.write_row(row)
    cur.execute("CREATE TEMP TABLE bf AS SELECT *, (extract(epoch FROM landed_at)"
                " * 1000000)::bigint AS landed_us FROM batch_files"
                " WHERE stream_name = ANY(%(streams)s)", {"streams": streams})


def check_files(cur, checks: Checks, listed_us: int, grace_us: int) -> None:
    """R1 disk <-> batch_files, R2 partial reads."""
    missing = fetch(cur, """SELECT d.stream_name, d.file_name, d.lines FROM disk d
                            LEFT JOIN bf b USING (stream_name, file_name)
                            WHERE b.file_name IS NULL AND d.landed_us <= %(cutoff)s
                            ORDER BY 1, 2""", {"cutoff": listed_us - grace_us})
    pending = fetch(cur, """SELECT count(*)
                            FROM disk d LEFT JOIN bf b USING (stream_name, file_name)
                            WHERE b.file_name IS NULL AND d.landed_us > %(cutoff)s""",
                    {"cutoff": listed_us - grace_us})[0][0]
    checks.check("R1a files on disk never committed", len(missing), missing,
                 f"{pending} landed within the grace period, pending")
    gone = fetch(cur, """SELECT b.stream_name, b.file_name FROM bf b
                         LEFT JOIN disk d USING (stream_name, file_name)
                         WHERE d.file_name IS NULL AND b.landed_us <= %(listed)s
                         ORDER BY 1, 2""", {"listed": listed_us})
    after = fetch(cur, """SELECT count(*)
                          FROM bf b LEFT JOIN disk d USING (stream_name, file_name)
                          WHERE d.file_name IS NULL AND b.landed_us > %(listed)s""",
                  {"listed": listed_us})[0][0]
    checks.check("R1b committed files no longer on disk", len(gone), gone,
                 f"{after} landed after the folder was listed")

    short = fetch(cur, """SELECT b.stream_name, b.file_name, b.lines AS read, d.lines AS on_disk
                          FROM bf b JOIN disk d USING (stream_name, file_name)
                          WHERE b.lines <> d.lines ORDER BY 1, 2""")
    checks.check("R2a committed files whose line count differs from disk (partial read)",
                 len(short), short)
    moved = fetch(cur, """SELECT b.stream_name, b.file_name, b.landed_at,
                                 to_timestamp(d.landed_us / 1e6) AS on_disk
                          FROM bf b JOIN disk d USING (stream_name, file_name)
                          WHERE b.landed_us <> d.landed_us ORDER BY 1, 2""")
    checks.check("R2b committed files changed on disk after they were read", len(moved), moved)
    name_clashes = fetch(cur, """SELECT file_name, array_agg(DISTINCT lines ORDER BY lines)
                                FROM disk GROUP BY file_name
                                HAVING count(DISTINCT lines) > 1 ORDER BY 1""")
    checks.check("R2c file names on disk in two folders with different line counts",
                 len(name_clashes), name_clashes)


def check_lines(cur, checks: Checks) -> None:
    """R3 per file: data lines (plus a bad_header file's header) = sources + quarantine copies."""
    per_file = fetch(cur, """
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
    checks.check("R3 files whose data lines != event_sources + quarantine",
                 len(per_file), per_file)


# Copies a table holds of the files a stream read, and the rows a stream stored in a table.
COPIES_OF_STREAM_FILES = sql.SQL("""SELECT coalesce(sum(copies), 0) FROM {}
                                    WHERE file_name IN (SELECT file_name FROM bf
                                                        WHERE stream_name = %(stream)s)""")
ROWS_OF_STREAM = sql.SQL("SELECT count(*) FROM {} WHERE stream_name = %(stream)s")


def check_stream(cur, checks: Checks, stream: str) -> None:
    """R4 batch_files -> ledger, R5 tables -> ledger, R6 no gap in batch ids, for one stream."""
    ledger = fetch(cur, """SELECT count(*), coalesce(sum(files), 0), coalesce(sum(lines), 0),
                                  coalesce(sum(data_lines), 0), coalesce(sum(keyed_rows), 0),
                                  coalesce(sum(new_sources), 0), coalesce(sum(new_events), 0),
                                  coalesce(sum(quarantined_lines), 0), coalesce(max(batch_id), -1)
                           FROM batch_ledger WHERE stream_name = %(stream)s""",
                   {"stream": stream})[0]
    (batches, ledger_files, ledger_lines, ledger_data, ledger_keyed, ledger_sources,
     ledger_events, ledger_quarantined, max_id) = ledger
    files_read, lines_read, data_read = fetch(
        cur, """SELECT count(*), coalesce(sum(lines), 0), coalesce(sum(data_lines), 0)
                FROM bf WHERE stream_name = %(stream)s""", {"stream": stream})[0]
    # Rows are stored once per file, by whichever stream read the file first; a
    # stream that re-reads a folder (a new checkpoint) adds no rows, so keyed and
    # quarantined lines are matched by the stream's files, new rows by its name.
    keyed_in_tables = fetch(cur, COPIES_OF_STREAM_FILES.format(sql.Identifier("event_sources")),
                            {"stream": stream})[0][0]
    quarantined_in_tables = fetch(cur, COPIES_OF_STREAM_FILES.format(sql.Identifier("quarantine")),
                                  {"stream": stream})[0][0]
    sources_stored = fetch(cur, ROWS_OF_STREAM.format(sql.Identifier("event_sources")),
                           {"stream": stream})[0][0]
    events_stored = fetch(cur, ROWS_OF_STREAM.format(sql.Identifier("events")),
                          {"stream": stream})[0][0]
    say(f"# {stream}: {batches} batches; ledger files {ledger_files}, lines {ledger_lines}, "
        f"data {ledger_data}, keyed {ledger_keyed}, new sources {ledger_sources}, "
        f"new events {ledger_events}, quarantined {ledger_quarantined}")
    file_diffs = [(name, ledger_value, table_value) for name, ledger_value, table_value in [
                      ("files", ledger_files, files_read),
                      ("lines", ledger_lines, lines_read),
                      ("data_lines", ledger_data, data_read)] if ledger_value != table_value]
    checks.check(f"R4 {stream}: ledger totals that differ from batch_files",
                 len(file_diffs), file_diffs)
    row_diffs = [(name, ledger_value, table_value) for name, ledger_value, table_value in [
                     ("keyed_rows vs event_sources copies of its files",
                      ledger_keyed, keyed_in_tables),
                     ("new_sources vs event_sources rows it stored",
                      ledger_sources, sources_stored),
                     ("new_events vs events rows it stored", ledger_events, events_stored),
                     ("quarantined vs quarantine copies of its files",
                      ledger_quarantined, quarantined_in_tables)]
                 if ledger_value != table_value]
    checks.check(f"R5 {stream}: ledger totals that differ from the tables",
                 len(row_diffs), row_diffs)
    checks.check(f"R6 {stream}: missing batch ids in 0..{max_id}", max_id + 1 - batches,
                 [(stream, "batches", batches, "max id", max_id)])


EVENTS_WITHOUT_SOURCE = """
    SELECT e.event_key, e.file_name FROM events e
    WHERE NOT EXISTS (SELECT 1 FROM event_sources s
                      WHERE s.event_key = e.event_key AND s.file_name = e.file_name)"""


def check_sources(cur, checks: Checks) -> None:
    """R7 every event has the source row of the file it first arrived in."""
    orphans = fetch(cur, sql.SQL("{} ORDER BY 1 LIMIT %(limit)s").format(
        sql.SQL(EVENTS_WITHOUT_SOURCE)), {"limit": DETAIL_ROWS})
    orphan_count = fetch(cur, sql.SQL("SELECT count(*) FROM ({}) AS orphans").format(
        sql.SQL(EVENTS_WITHOUT_SOURCE)))[0][0]
    checks.check("R7 events without the source row of their first file", orphan_count, orphans)


SCOREBOARD_DIFFERENCES = sql.SQL("""
    WITH r AS ({recount})
    SELECT coalesce(r.category, s.category), coalesce(r.minute, s.minute),
           r.views, s.views, r.cart_adds, s.cart_adds, r.purchases, s.purchases
    FROM r FULL JOIN scoreboard s USING (category, minute)
    WHERE r.views IS DISTINCT FROM s.views OR r.cart_adds IS DISTINCT FROM s.cart_adds
       OR r.purchases IS DISTINCT FROM s.purchases
    ORDER BY 1, 2""").format(recount=sql.SQL(SCOREBOARD_RECOUNT))


def check_scoreboard(cur, checks: Checks) -> None:
    """R8 every scoreboard cell equals a recount from events."""
    differing_cells = fetch(cur, SCOREBOARD_DIFFERENCES)
    events, board_total, purchases, board_purchases = fetch(
        cur, """SELECT (SELECT count(*) FROM events),
                       (SELECT coalesce(sum(views + cart_adds + purchases), 0) FROM scoreboard),
                       (SELECT count(*) FROM events WHERE event_type = 'purchase'),
                       (SELECT coalesce(sum(purchases), 0) FROM scoreboard)""")[0]
    say(f"# events {events}, scoreboard total {board_total}; "
        f"purchase events {purchases}, scoreboard purchases {board_purchases}")
    checks.check("R8 scoreboard cells that differ from a recount of events (recount, board)",
                 len(differing_cells), differing_cells)


def main() -> int:
    """List the folders, run checks R1-R8, print one line per check."""
    parser = argparse.ArgumentParser(
        description="Prove every feed line is stored exactly once and the scoreboard equals "
                    "the raw events (checks R1-R8, see the module docstring).")
    parser.add_argument("schema", help="schema the streams wrote to")
    parser.add_argument("streams", nargs="+", metavar="STREAM=FOLDER",
                        help="each stream and the folder it read (container path)")
    parser.add_argument("--grace", type=float, default=0.0,
                        help="seconds: files newer than this and not yet committed are pending")
    args = parser.parse_args()
    pairs = [pair.split("=", 1) for pair in args.streams]
    if any(len(pair) != 2 for pair in pairs):
        parser.error("each stream is given as NAME=FOLDER")
    missing = [folder for _, folder in pairs if not os.path.isdir(folder)]
    if missing:
        parser.error(f"folder not found in the Spark container: {', '.join(missing)} "
                     "(live run 1 and the dev feed are under /opt/kloudkart/landing_host; "
                     "newer runs under /opt/kloudkart/landing)")

    spark = spark_session("kloudkart-reconcile")
    try:
        # The moment the folders are listed. A file that lands after it cannot be in the
        # listing, but the job (if running) may store it before batch_files is read below: R1b
        # leaves such files out and counts them, as R1a does with --grace (found in the drill 1
        # rehearsal).
        listed_at = utc_now()
        disk = [row for stream, folder in pairs for row in disk_files(spark, stream, folder)]
    finally:
        spark.stop()
    streams = [stream for stream, _ in pairs]
    say(f"# schema {args.schema}; streams "
        + ", ".join(f"{stream} <- {folder}" for stream, folder in pairs))
    say(f"# files on disk {len(disk)}, lines on disk {sum(row.lines for row in disk)}; "
        f"grace {args.grace:g}s")

    checks = Checks()
    with psycopg.connect() as conn:
        cur = conn.cursor()
        load_temp_tables(cur, args.schema, disk, streams)
        check_files(cur, checks, int(listed_at.timestamp() * 1_000_000),
                    int(args.grace * 1_000_000))
        check_lines(cur, checks)
        for stream in streams:
            check_stream(cur, checks, stream)
        check_sources(cur, checks)
        check_scoreboard(cur, checks)
        conn.rollback()        # nothing to keep: the temp tables go with the session

    failed = checks.failed
    say(f"# {'RECONCILED' if not failed else f'{len(failed)} FAILED: ' + '; '.join(failed)}")
    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main())
