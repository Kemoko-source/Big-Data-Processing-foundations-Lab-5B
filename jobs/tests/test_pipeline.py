"""test_pipeline.py <schema>: tests that make every quarantine reason and normalisation rule
fire, then check the PostgreSQL write for duplicate safety.

    ./scripts/run_tests.sh            (applies sql/ to schema test_unit, then runs this)

Part 1, transform: invented rows in small CSV files written to a temporary folder inside the
container (never landing/), read with the job's own reader and prepare().
Part 2, writer: the prepared rows written to <schema> with the job's own write_batch(): a
first batch, then a byte-for-byte copy of one file under a new name (a re-upload) as a second
batch, which must add no event and no scoreboard count.

Every row here is invented. Exit code 0 only if every check passed.
"""
import datetime as dt
import os
import sys
import tempfile

import psycopg
from psycopg import sql

from kloudkart.contract import HEADER, LINE_SCHEMA
from kloudkart.feed import file_columns
from kloudkart.session import spark_session
from kloudkart.transform import prepare
from kloudkart.writer import STAGE_COLUMNS, is_committed, write_batch

H = ",".join(HEADER)
FAILS = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail and not ok else ""),
          flush=True)
    if not ok:
        FAILS.append(name)


# ------------------------------------------------------------------------- test feed
F1 = "events_900001_20260105T110000.csv"     # documented header, one row per rule
F1_LINES = [
    H,
    "t-01,2026-01-05 10:00:00,s-t1,c-t1,9001,Fashion,view,1,100.00,GHS,android,Accra",
    "t-02,2026-01-05T10:00:00+00:00,s-t1,c-t1,9001,Fashion,PAGE_VIEW,1,100.00,GHS,android,Accra",
    "t-03,1767607200000,s-t2,,9002,Groceries,product_view,1,50.00,GHS,ios,Tema",
    't-04,05/01/2026 10:30,s-t3,c-t3,9003, Phones & Accessories ,checkout,2,"1,240.00",GHS,desktop,"Tema, Greater Accra"',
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
F2_LINES = [H + ",ab_variant",
            "t-20,2026-01-05 11:10:00,s-t20,c-t20,9010,Fashion,add_to_cart,1,100.00,GHS,ios,Ho,A"]
F3 = "events_900003_20260105T110006.csv"     # no header: read by position
F3_LINES = ["t-30,2026-01-05 11:11:00,s-t30,,9011,Appliances,cart_add,1,2000.00,GHS,ios,Ho"]
F4 = "events_900004_20260105T110009.csv"     # reordered header: columns cannot be trusted
F4_LINES = ["event_time,event_id," + ",".join(HEADER[2:]),
            "2026-01-05 11:12:00,t-40,s-t40,,9012,Fashion,view,1,10.00,GHS,ios,Ho"]
F5 = "events_900005_20260105T110012.csv"     # header in other capitals
F5_LINES = [H.title().replace("_Id", "_ID"),
            "t-50,2026-01-05 11:13:00,s-t50,,9013,Fashion,view,1,10.00,GHS,ios,Ho"]
F6 = "events_900006_20260105T120000.csv"     # a re-upload: F1's bytes under a new name

EXPECT_F1 = {   # line index in F1_LINES -> (kind, reason, event_type, event_time, price_ghs, category)
    0: ("header", None, None, None, None, None),
    1: ("event", None, "view", "2026-01-05 10:00:00.000000+00", "100.00", "fashion"),
    2: ("event", None, "view", "2026-01-05 10:00:00.000000+00", "100.00", "fashion"),
    3: ("event", None, "view", "2026-01-05 10:00:00.000000+00", "50.00", "groceries"),
    4: ("event", None, "purchase", "2026-01-05 10:30:00.000000+00", "1240.00",
        "phones and accessories"),
    5: ("event", None, "purchase", "2026-01-05 11:00:00.000000+00", "2400.00", "appliances"),
    6: ("event", None, "cart_add", "2026-01-05 11:01:00.000000+00", "240.00", "appliances"),
    7: ("event", None, "view", "2026-01-05 11:02:00.000000+00", None, "groceries"),
    8: ("quarantine", "bad_quantity_or_price", None, None, None, None),
    9: ("quarantine", "bad_quantity_or_price", None, None, None, None),
    10: ("quarantine", "bad_quantity_or_price", None, None, None, None),
    11: ("quarantine", "bad_event_time", None, None, None, None),
    12: ("quarantine", "bad_event_time", None, None, None, None),
    13: ("quarantine", "bad_event_time", None, None, None, None),
    14: ("quarantine", "unknown_event_type", None, None, None, None),
    15: ("quarantine", "short_line", None, None, None, None),
    16: ("event", None, "view", "2026-01-05 12:00:00.000000+00", "100.00", "fashion"),
    17: ("blank", None, None, None, None, None),
}


def write_feed(folder: str, files: dict) -> None:
    for name, lines in files.items():
        with open(os.path.join(folder, name), "w", newline="") as fh:
            fh.write("\r\n".join(lines) + "\r\n")     # the generator's csv.writer endings


def prepared(spark, folder: str, names: list) -> list:
    df = file_columns(spark.read.schema(LINE_SCHEMA)
                      .text([os.path.join(folder, n) for n in names]))
    return [r.asDict() for r in prepare(df).select(*STAGE_COLUMNS).collect()]


# --------------------------------------------------------------------- part 1: transform
def test_transform(spark, folder: str) -> list:
    rows = prepared(spark, folder, [F1, F2, F3, F4, F5])
    by_line = {}
    for row in rows:
        by_line.setdefault((row["file_name"], row["line"]), []).append(row)

    def one(fname, line):
        got = by_line.get((fname, line), [])
        return got[0] if len(got) == 1 else None

    for index, exp in EXPECT_F1.items():
        line = F1_LINES[index]
        row = one(F1, line)
        if row is None:
            check(f"F1 line {index}: read once", False, f"found {len(by_line.get((F1, line), []))}")
            continue
        kind, reason, etype, etime, ghs, cat = exp
        got = (row["kind"], row["reason"], row["event_type"] if kind == "event" else None,
               row["event_time"] if kind == "event" else None,
               row["price_ghs"] if kind == "event" else None,
               row["category"] if kind == "event" else None)
        check(f"F1 line {index}: {kind}{' ' + reason if reason else ''}"
              f"{' ' + etype if etype else ''}", got == exp, f"got {got}")

    key_of = lambda index: one(F1, F1_LINES[index])["event_key"]
    check("K3: same event, new id, other spelling and time format -> same key (b')",
          key_of(1) == key_of(2))
    check("K3: same id, different event -> different key (c)", key_of(1) != key_of(16))
    check("K3: different events -> different keys", len({key_of(index) for index in (1, 3, 4, 5, 6, 7)}) == 6)

    row = one(F2, F2_LINES[1])
    check("ab_variant header: row is an event", row is not None and row["kind"] == "event",
          str(row and row["kind"]))
    row = one(F2, F2_LINES[0])
    check("ab_variant header: header line counted as header", row is not None
          and (row["line_kind"], row["kind"]) == ("header", "header"))
    row = one(F3, F3_LINES[0])
    check("no header: row read by position", row is not None and row["kind"] == "event"
          and row["event_type"] == "cart_add" and row["price_ghs"] == "2000.00", str(row))
    for fname, lines, label in [(F4, F4_LINES, "reordered"), (F5, F5_LINES, "other-case")]:
        header_row, data_row = one(fname, lines[0]), one(fname, lines[1])
        check(f"{label} header: header line quarantined as bad_header",
              header_row is not None and (header_row["line_kind"], header_row["kind"], header_row["reason"])
              == ("header", "quarantine", "bad_header"), str(header_row))
        check(f"{label} header: data line quarantined as bad_header",
              data_row is not None and (data_row["line_kind"], data_row["kind"], data_row["reason"])
              == ("data", "quarantine", "bad_header"), str(data_row))
    check("every line read exactly once",
          len(rows) == len(F1_LINES) + len(F2_LINES) + len(F3_LINES) + len(F4_LINES)
          + len(F5_LINES), f"{len(rows)} rows")
    return rows


# ------------------------------------------------------------------------ part 2: writer
def query(schema: str, statement: str):
    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
        cur.execute(statement)
        return cur.fetchone()


def test_writer(spark, folder: str, schema: str, rows: list) -> None:
    with psycopg.connect() as conn:         # start empty: tables come from sql/ (run_tests.sh)
        conn.execute(sql.SQL("TRUNCATE {}.event_sources, {}.events, {}.quarantine, "
                             "{}.batch_files, {}.batch_ledger, {}.scoreboard")
                     .format(*[sql.Identifier(schema)] * 6))
    stream = "test_unit_v1"
    as_tuples = lambda prepared: [tuple(row[column] for column in STAGE_COLUMNS) for row in prepared]
    now = lambda: dt.datetime.now(dt.timezone.utc)

    first = write_batch(schema, stream, 0, as_tuples(rows), now())
    events_f1 = sum(1 for i, e in EXPECT_F1.items() if e[0] == "event")
    # F1: 8 event lines, of which lines 1 and 2 are one event (b'); F2, F3: 1 event each
    check("batch 0: new events = distinct keys", first["new_events"] == events_f1 - 1 + 2,
          str(first))
    check("batch 0: quarantined lines = 8 in F1 + 2 in F4 + 2 in F5",
          first["quarantined_lines"] == 12, str(first["quarantined_lines"]))
    check("batch 0: is_committed", is_committed(schema, stream, 0))
    board = query(schema, "SELECT sum(views), sum(cart_adds), sum(purchases) FROM scoreboard")
    # views: lines 1+2 (one event), 3, 7, 16; cart adds: 6, F2, F3; purchases: 4, 5
    check("scoreboard = events by type", board == (4, 3, 2), str(board))

    with open(os.path.join(folder, F1), "rb") as src, open(os.path.join(folder, F6), "wb") as dst:
        dst.write(src.read())
    second = write_batch(schema, stream, 1, as_tuples(prepared(spark, folder, [F6])), now())
    check("re-upload: no new event", second["new_events"] == 0, str(second))
    check("re-upload: no scoreboard change", second["scoreboard_cells"] == 0
          and query(schema, "SELECT sum(views), sum(cart_adds), sum(purchases) FROM scoreboard")
          == board)
    check("re-upload: every copy recorded in event_sources",
          second["new_sources"] == events_f1, str(second["new_sources"]))
    recon = query(schema, """SELECT (SELECT sum(data_lines) FROM batch_files),
                                    (SELECT sum(data_lines) FROM batch_ledger),
                                    (SELECT sum(keyed_rows + quarantined_lines) FROM batch_ledger)""")
    # the 2 bad_header header lines (F4, F5) are quarantined but are not data lines
    check("reconciliation: batch_files data lines = ledger data lines = keyed + quarantined - 2 "
          "bad headers", recon[0] == recon[1] == recon[2] - 2, str(recon))


def main() -> int:
    schema = sys.argv[1] if len(sys.argv) > 1 else "test_unit"
    spark = spark_session("kloudkart-tests")
    folder = tempfile.mkdtemp(prefix="kloudkart_test_")
    write_feed(folder, {F1: F1_LINES, F2: F2_LINES, F3: F3_LINES, F4: F4_LINES, F5: F5_LINES})
    print(f"# test feed in {folder} (inside the container), schema {schema}", flush=True)
    rows = test_transform(spark, folder)
    test_writer(spark, folder, schema, rows)
    spark.stop()
    print(f"# {'ALL PASSED' if not FAILS else f'{len(FAILS)} FAILED: ' + '; '.join(FAILS)}",
          flush=True)
    return 0 if not FAILS else 1


if __name__ == "__main__":
    sys.exit(main())
