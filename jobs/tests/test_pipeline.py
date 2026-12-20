"""test_pipeline.py [schema]: tests that make every quarantine reason and normalisation rule
fire, then check the PostgreSQL write for duplicate safety.

    ./scripts/run_tests.sh [schema]   (applies sql/ to the schema, default test_unit, then
                                      runs this)

Order: (0) empty the schema's tables and the test feed folder, (1) transform, (2) writer,
(3) a batch run again after its commit. Step 0 runs first and prints that it ran; the feed
folder is removed and Spark stopped in a `finally`, so a failed run leaves nothing behind.
Every expected count is worked out from the fixtures below (EXPECT_F1 and the other files'
declared outcomes), not typed in.

Part 1, transform: invented rows in small CSV files written to a fixed folder inside the
container, /tmp/kloudkart_test_<schema> (never landing/), read with the job's own reader and
prepare().
Part 2, writer: the prepared rows written to <schema> with the job's own write_batch(): a
first batch, then a byte-for-byte copy of one file under a new name (a re-upload) as a second
batch, which must add no event and no scoreboard count.

Every row here is invented. Exit code 0 only if every check passed.
"""
import argparse
import io
import os
import shutil
import sys
from collections import Counter
from contextlib import redirect_stdout
from typing import NamedTuple, Optional

import psycopg
from psycopg import sql

from kloudkart.batch import handle_batch
from kloudkart.clock import utc_now
from kloudkart.columns import STAGE_COLUMNS
from kloudkart.contract import HEADER, LINE_SCHEMA
from kloudkart.feed import file_columns
from kloudkart.session import spark_session
from kloudkart.transform import prepare
from kloudkart.writer import is_committed, write_batch
from tests.report import Results

HEADER_LINE = ",".join(HEADER)
RESULTS = Results()


# ------------------------------------------------------------------------- test feed
F1 = "events_900001_20260105T110000.csv"     # documented header, one row per rule
F1_LINES = [
    HEADER_LINE,
    "t-01,2026-01-05 10:00:00,s-t1,c-t1,9001,Fashion,view,1,100.00,GHS,android,Accra",
    "t-02,2026-01-05T10:00:00+00:00,s-t1,c-t1,9001,Fashion,PAGE_VIEW,1,100.00,GHS,android,Accra",
    "t-03,1767607200000,s-t2,,9002,Groceries,product_view,1,50.00,GHS,ios,Tema",
    't-04,05/01/2026 10:30,s-t3,c-t3,9003, Phones & Accessories ,checkout,2,"1,240.00",GHS,'
    'desktop,"Tema, Greater Accra"',
    "t-05,2026-01-05 11:00:00,s-t4,c-t4,9004,Appliances,purchase,1,240000,GHp,android,Kumasi",
    "t-06,2026-01-05 11:01:00,s-t4,c-t4,9004,Appliances,AddToCart,1,GHS 240.00,GHS,android,Kumasi",
    "t-07,2026-01-05 11:02:00,s-t5,,9005,Groceries,view,-1,null,GHS,ios,Ho",
    "t-08,2026-01-05 11:03:00,s-t5,,9005,Groceries,purchase,1,N/A,GHS,ios,Ho",
    "t-09,2026-01-05 11:04:00,s-t5,,9005,Groceries,PURCHASE,0,50.00,GHS,ios,Ho",
    "t-10,2026-01-05 11:05:00,s-t5,,9005,Groceries,purchase,-2,50.00,GHS,ios,Ho",
    "t-11,not_a_date,s-t6,,9006,Fashion,view,1,10.00,GHS,ios,Ho",
    "t-12,2026-13-45 99:99:99,s-t6,,9006,Fashion,view,1,10.00,GHS,ios,Ho",
    "t-13,,s-t6,,9006,Fashion,view,1,10.00,GHS,ios,Ho",
    "t-14,2026-01-05 11:06:00,s-t6,,9006,Fashion,refund,1,10.00,GHS,ios,Ho",
    "t-15,2026-01-05 11:07:00,s-t7,c-t7",
    "t-01,2026-01-05 12:00:00,s-t9,c-t9,9009,Fashion,view,1,100.00,GHS,android,Accra",
    "",
]
F2 = "events_900002_20260105T110003.csv"     # documented header with ab_variant
F2_LINES = [HEADER_LINE + ",ab_variant",
            "t-20,2026-01-05 11:10:00,s-t20,c-t20,9010,Fashion,add_to_cart,1,100.00,GHS,ios,Ho,A"]
F3 = "events_900003_20260105T110006.csv"     # no header: read by position
F3_LINES = ["t-30,2026-01-05 11:11:00,s-t30,,9011,Appliances,cart_add,1,2000.00,GHS,ios,Ho"]
F4 = "events_900004_20260105T110009.csv"     # reordered header: columns cannot be trusted
F4_LINES = ["event_time,event_id," + ",".join(HEADER[2:]),
            "2026-01-05 11:12:00,t-40,s-t40,,9012,Fashion,view,1,10.00,GHS,ios,Ho"]
F5 = "events_900005_20260105T110012.csv"     # header in other capitals
F5_LINES = [HEADER_LINE.title().replace("_Id", "_ID"),
            "t-50,2026-01-05 11:13:00,s-t50,,9013,Fashion,view,1,10.00,GHS,ios,Ho"]
F6 = "events_900006_20260105T120000.csv"     # a re-upload: F1's bytes under a new name

# The other files' declared outcomes, from which the writer's expected counts are worked out.
EVENTS_OUTSIDE_F1 = {F2: "cart_add", F3: "cart_add"}   # one event each (add_to_cart, cart_add)
BAD_HEADER_FILES = {F4: F4_LINES, F5: F5_LINES}       # every line, header too, quarantined
SAME_EVENT_LINES = (1, 2)    # F1 lines that are one event under two ids (finding b')


class Expect(NamedTuple):
    """What one line of F1 must become. Event fields are None for headers, blanks and
    quarantined lines."""
    kind: str
    reason: Optional[str] = None
    event_type: Optional[str] = None
    event_time: Optional[str] = None
    price_ghs: Optional[str] = None
    category: Optional[str] = None


EXPECT_F1 = {   # line index in F1_LINES -> what that line must become
    0: Expect("header"),
    1: Expect("event", event_type="view", event_time="2026-01-05 10:00:00.000000+00",
                price_ghs="100.00", category="fashion"),
    2: Expect("event", event_type="view", event_time="2026-01-05 10:00:00.000000+00",
                price_ghs="100.00", category="fashion"),
    3: Expect("event", event_type="view", event_time="2026-01-05 10:00:00.000000+00",
                price_ghs="50.00", category="groceries"),
    4: Expect("event", event_type="purchase", event_time="2026-01-05 10:30:00.000000+00",
                price_ghs="1240.00", category="phones and accessories"),
    5: Expect("event", event_type="purchase", event_time="2026-01-05 11:00:00.000000+00",
                price_ghs="2400.00", category="appliances"),
    6: Expect("event", event_type="cart_add", event_time="2026-01-05 11:01:00.000000+00",
                price_ghs="240.00", category="appliances"),
    7: Expect("event", event_type="view", event_time="2026-01-05 11:02:00.000000+00",
                price_ghs=None, category="groceries"),
    8: Expect("quarantine", reason="bad_quantity_or_price"),
    9: Expect("quarantine", reason="bad_quantity_or_price"),
    10: Expect("quarantine", reason="bad_quantity_or_price"),
    11: Expect("quarantine", reason="bad_event_time"),
    12: Expect("quarantine", reason="bad_event_time"),
    13: Expect("quarantine", reason="bad_event_time"),
    14: Expect("quarantine", reason="unknown_event_type"),
    15: Expect("quarantine", reason="short_line"),
    16: Expect("event", event_type="view", event_time="2026-01-05 12:00:00.000000+00",
                price_ghs="100.00", category="fashion"),
    17: Expect("blank"),
}


def write_feed(folder: str, files: dict) -> None:
    """Write the invented feed files {name: lines} into folder, with CRLF line ends."""
    for name, lines in files.items():
        with open(os.path.join(folder, name), "w", encoding="utf-8", newline="") as feed_file:
            feed_file.write("\r\n".join(lines) + "\r\n")   # the generator's csv.writer endings


def read_files(spark, folder: str, names: list):
    """The files as the job's stream gives them to foreachBatch (lines plus file columns)."""
    return file_columns(spark.read.schema(LINE_SCHEMA)
                        .text([os.path.join(folder, name) for name in names]))


def prepared(spark, folder: str, names: list) -> list:
    """The job's transform of the named files, as dicts of the stage columns."""
    return [row.asDict()
            for row in prepare(read_files(spark, folder, names)).select(*STAGE_COLUMNS).collect()]


# --------------------------------------------------------------------- part 1: transform
def test_transform(spark, folder: str) -> list:
    """Part 1: every fixture line gets the kind, reason and values the job's rules give; returns
    the prepared rows for part 2."""
    rows = prepared(spark, folder, [F1, F2, F3, F4, F5])
    by_line = {}
    for row in rows:
        by_line.setdefault((row["file_name"], row["line"]), []).append(row)

    def one(fname, line):
        """The one prepared row of this file's line, or None if there are none or several."""
        got = by_line.get((fname, line), [])
        return got[0] if len(got) == 1 else None

    for index, expected in EXPECT_F1.items():
        line = F1_LINES[index]
        row = one(F1, line)
        if row is None:
            RESULTS.check(f"F1 line {index}: read once", False,
                          f"found {len(by_line.get((F1, line), []))}")
            continue
        is_event = expected.kind == "event"
        got = Expect(row["kind"], row["reason"],
                     *(row[field] if is_event else None
                       for field in ("event_type", "event_time", "price_ghs", "category")))
        RESULTS.check(f"F1 line {index}: {expected.kind}"
                      f"{' ' + expected.reason if expected.reason else ''}"
                      f"{' ' + expected.event_type if expected.event_type else ''}",
                      got == expected, f"got {got}")

    def key_of(index: int) -> str:
        """The business key of F1's line <index>. A line that gives no row gets a marker
        of its own, so a missing row fails the key checks instead of raising or matching
        another line's key."""
        row = one(F1, F1_LINES[index])
        return row["event_key"] if row is not None else f"<no row for F1 line {index}>"

    RESULTS.check("K3: same event, new id, other spelling and time format -> same key (b')",
                  key_of(SAME_EVENT_LINES[0]) == key_of(SAME_EVENT_LINES[1]))
    RESULTS.check("K3: same id, different event -> different key (c)", key_of(1) != key_of(16))
    distinct_events = (1, 3, 4, 5, 6, 7)
    RESULTS.check("K3: different events -> different keys",
                  len({key_of(index) for index in distinct_events}) == len(distinct_events))

    row = one(F2, F2_LINES[1])
    RESULTS.check("ab_variant header: row is an event", row is not None and row["kind"] == "event",
                  str(row and row["kind"]))
    row = one(F2, F2_LINES[0])
    RESULTS.check("ab_variant header: header line counted as header", row is not None
                  and (row["line_kind"], row["kind"]) == ("header", "header"))
    row = one(F3, F3_LINES[0])
    RESULTS.check("no header: row read by position", row is not None and row["kind"] == "event"
                  and row["event_type"] == "cart_add" and row["price_ghs"] == "2000.00", str(row))
    for fname, lines, label in [(F4, F4_LINES, "reordered"), (F5, F5_LINES, "other-case")]:
        header_row, data_row = one(fname, lines[0]), one(fname, lines[1])
        RESULTS.check(f"{label} header: header line quarantined as bad_header",
                      header_row is not None
                      and (header_row["line_kind"], header_row["kind"], header_row["reason"])
                      == ("header", "quarantine", "bad_header"), str(header_row))
        RESULTS.check(f"{label} header: data line quarantined as bad_header",
                      data_row is not None
                      and (data_row["line_kind"], data_row["kind"], data_row["reason"])
                      == ("data", "quarantine", "bad_header"), str(data_row))
    RESULTS.check("every line read exactly once",
                  len(rows) == len(F1_LINES) + len(F2_LINES) + len(F3_LINES) + len(F4_LINES)
                  + len(F5_LINES), f"{len(rows)} rows")
    return rows


# ------------------------------------------------------------------------ part 2: writer
def query(schema: str, statement: str):
    """First row of a statement run in the schema (search_path set to it)."""
    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
        cur.execute(statement)
        return cur.fetchone()


def as_tuples(rows: list) -> list:
    """Prepared rows in write_batch's column order."""
    return [tuple(row[column] for column in STAGE_COLUMNS) for row in rows]


def expected_from_fixtures() -> dict:
    """What batch 0 (F1-F5) must write, worked out from the fixtures' declared outcomes."""
    f1_event_lines = [index for index, expected in EXPECT_F1.items() if expected.kind == "event"]
    distinct_f1 = [index for index in f1_event_lines if index not in SAME_EVENT_LINES[1:]]
    types = Counter([EXPECT_F1[index].event_type for index in distinct_f1]
                    + list(EVENTS_OUTSIDE_F1.values()))
    quarantined_f1 = sum(1 for expected in EXPECT_F1.values() if expected.kind == "quarantine")
    return {
        "f1_event_lines": len(f1_event_lines),
        "new_events": len(distinct_f1) + len(EVENTS_OUTSIDE_F1),
        "quarantined": quarantined_f1 + sum(map(len, BAD_HEADER_FILES.values())),
        "board": (types["view"], types["cart_add"], types["purchase"]),
        "bad_header_lines": len(BAD_HEADER_FILES),   # one header line in each such file
    }


def scoreboard_totals(schema: str):
    """(views, cart_adds, purchases) summed over the whole scoreboard."""
    return query(schema, "SELECT sum(views), sum(cart_adds), sum(purchases) FROM scoreboard")


def table_counts(schema: str):
    """(events, event_sources, batch_ledger) row counts."""
    return query(schema, """SELECT (SELECT count(*) FROM events),
                                    (SELECT count(*) FROM event_sources),
                                    (SELECT count(*) FROM batch_ledger)""")


def test_writer(spark, folder: str, schema: str, rows: list) -> None:
    """Part 2: writes, replays and late batches against the schema's tables."""
    stream = f"{schema}_v1"
    want = expected_from_fixtures()
    first = write_batch(schema, stream, 0, as_tuples(rows), utc_now())
    RESULTS.check(f"batch 0: new events = distinct keys ({want['new_events']})",
                  first["new_events"] == want["new_events"], str(first))
    RESULTS.check(f"batch 0: quarantined lines = F1's quarantined lines + every line of the "
                  f"bad-header files ({want['quarantined']})",
                  first["quarantined_lines"] == want["quarantined"],
                  str(first["quarantined_lines"]))
    RESULTS.check("batch 0: is_committed", is_committed(schema, stream, 0))
    board = scoreboard_totals(schema)
    RESULTS.check(f"scoreboard = events by type {want['board']}", board == want["board"],
                  str(board))

    with open(os.path.join(folder, F1), "rb") as source, \
            open(os.path.join(folder, F6), "wb") as copy:
        copy.write(source.read())
    second = write_batch(schema, stream, 1, as_tuples(prepared(spark, folder, [F6])), utc_now())
    RESULTS.check("re-upload: no new event", second["new_events"] == 0, str(second))
    RESULTS.check("re-upload: no scoreboard change",
                  second["scoreboard_cells"] == 0 and scoreboard_totals(schema) == board)
    RESULTS.check("re-upload: every copy recorded in event_sources",
                  second["new_sources"] == want["f1_event_lines"], str(second["new_sources"]))
    recon = query(schema, """SELECT (SELECT sum(data_lines) FROM batch_files),
                                    (SELECT sum(data_lines) FROM batch_ledger),
                                    (SELECT sum(keyed_rows + quarantined_lines)
                                     FROM batch_ledger)""")
    # the bad_header files' header lines are quarantined but are not data lines
    RESULTS.check(f"reconciliation: batch_files data lines = ledger data lines = keyed + "
                  f"quarantined - {want['bad_header_lines']} bad headers",
                  recon[0] == recon[1] == recon[2] - want["bad_header_lines"], str(recon))


def test_rerun_after_commit(spark, folder: str, schema: str) -> None:
    """A crash after a batch's database commit but before Spark's checkpoint recorded it:
    on restart Spark runs that batch again, with the same id and the same files. The job's
    own per-batch function (kloudkart.batch.handle_batch, what foreachBatch calls) must see
    the batch in batch_ledger and write nothing."""
    stream = f"{schema}_v1"
    counts_before, board_before = table_counts(schema), scoreboard_totals(schema)
    log = io.StringIO()
    with redirect_stdout(log):
        result = handle_batch(read_files(spark, folder, [F1, F2, F3, F4, F5]), 0, schema, stream)
    logged = log.getvalue().strip()
    print(f"      (job log: {logged})", flush=True)
    RESULTS.check("re-run of committed batch 0 (commit landed, checkpoint did not): "
                  "skipped and the skip logged",
                  result is None and "batch 0: already in batch_ledger, skipped" in logged,
                  logged)
    counts_after, board_after = table_counts(schema), scoreboard_totals(schema)
    RESULTS.check("re-run of committed batch 0: events, event_sources, batch_ledger and "
                  "scoreboard unchanged",
                  counts_after == counts_before and board_after == board_before,
                  f"before {counts_before} {board_before}, after {counts_after} {board_after}")


TABLES = ("event_sources", "events", "quarantine", "batch_files", "batch_ledger", "scoreboard")


def reset(schema: str, folder: str) -> None:
    """Step 0, before any test: empty the schema's tables (created from sql/ by run_tests.sh)
    and recreate the test feed folder. Refuses any schema not named test_*: it empties it."""
    if not schema.startswith("test_"):
        raise SystemExit(f"schema {schema!r} refused: the tests empty it, so it must be test_*")
    with psycopg.connect() as conn:
        conn.execute(sql.SQL("TRUNCATE {}").format(
            sql.SQL(", ").join(sql.Identifier(schema, table) for table in TABLES)))
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder)
    print(f"# step 0: emptied {schema}'s {len(TABLES)} tables; test feed in {folder} "
          "(inside the container)", flush=True)


def main() -> int:
    """Empty the schema, run parts 1 and 2. Exit code 0 only if every check passed."""
    parser = argparse.ArgumentParser(description="Transform and writer tests (invented rows).")
    parser.add_argument("schema", nargs="?", default="test_unit",
                        help="throwaway schema whose tables come from sql/ (default test_unit)")
    schema = parser.parse_args().schema
    folder = f"/tmp/kloudkart_test_{schema}"
    spark = None
    try:
        reset(schema, folder)
        spark = spark_session("kloudkart-tests")
        write_feed(folder, {F1: F1_LINES, F2: F2_LINES, F3: F3_LINES, F4: F4_LINES, F5: F5_LINES})
        rows = test_transform(spark, folder)
        test_writer(spark, folder, schema, rows)
        test_rerun_after_commit(spark, folder, schema)
    finally:
        if spark is not None:
            spark.stop()
        shutil.rmtree(folder, ignore_errors=True)
    return RESULTS.summary()


if __name__ == "__main__":
    sys.exit(main())
