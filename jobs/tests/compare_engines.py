"""compare_engines.py <spark_schema> <spark_stream> <poller_schema> <poller_stream>: do the Spark
job and the plain-Python poller store exactly the same rows from the same files?

    ./scripts/dc.sh exec -T -w /opt/kloudkart/jobs spark python3 -m tests.compare_engines \
        test_root test_root_v1 test_poller test_poller_v1

Run as a module from jobs/ (as every test suite is), so it can import the kloudkart package.

Compared, restricted to the files both streams read (by file name):
  batch_files    lines, blank, header and data lines per file
  events         every event key, and every stored column of each event
  event_sources  (file, key, event_id, copies)
  quarantine     (file, line hash, reason, copies)
  scoreboard     every (category, minute) cell, recounted from each engine's events of those files
                 with the job's own recount (kloudkart.recount, as reconcile.py's R8); each
                 stored scoreboard also counts files outside the common set, so the two stored
                 tables are not comparable; both sides are recounted the same way
Both sides run the same query text with only the schema and stream changed (each written into
the query as a quoted identifier and a quoted literal, sql.Identifier / sql.Literal, the one
style used throughout, because each side's query is nested in others), so every value is
normalised identically on each side. EXCEPT ALL compares NULLs as equal (a blank category
matches a blank category), so no coalesce is needed. Before comparing, each check's key must be
unique on both sides (KEYS below); a check whose key repeats is reported and refused, never
diffed, because a join or EXCEPT on a repeated key gives a meaningless count.
Prints the number of differences per table (and up to 5 examples). Exit code 0 only if none.
Read-only.
"""
import argparse
import sys

import psycopg
from psycopg import sql

from kloudkart.recount import SCOREBOARD_RECOUNT

CHECKS = {
    "batch_files": """
        SELECT file_name, lines, blank_lines, header_lines, data_lines FROM {s}.batch_files
        WHERE stream_name = {st} AND file_name IN (SELECT file_name FROM common)""",
    "events": """
        SELECT event_key, event_time, event_type, category, quantity, unit_price, currency,
               price_ghs, session_id, customer_id, product_id, device, city
        FROM {s}.events WHERE event_key IN (
            SELECT event_key FROM {s}.event_sources
            WHERE file_name IN (SELECT file_name FROM common))""",
    "event_sources": """
        SELECT file_name, event_key, event_id, copies FROM {s}.event_sources
        WHERE file_name IN (SELECT file_name FROM common)""",
    "quarantine": """
        SELECT file_name, line_sha256, reason, copies FROM {s}.quarantine
        WHERE file_name IN (SELECT file_name FROM common)""",
    # The job's recount (it reads a table called events), over this side's events of the
    # common files. Braces in the recount are doubled so .format leaves them alone.
    "scoreboard_recount": """
        WITH events AS (
            SELECT * FROM {s}.events WHERE event_key IN (
                SELECT event_key FROM {s}.event_sources
                WHERE file_name IN (SELECT file_name FROM common)))
        """ + SCOREBOARD_RECOUNT.replace("{", "{{").replace("}", "}}"),
}
# The columns that identify one row in each check: must be unique on each side. For the stored
# tables these are their primary keys in sql/01_tables.sql (batch_files' stream_name is fixed
# per side by the query).
KEYS = {
    "batch_files": "file_name",
    "events": "event_key",
    "event_sources": "file_name, event_key, event_id",
    "quarantine": "file_name, line_sha256",
    "scoreboard_recount": "category, minute",
}
EXAMPLES = 5


def side_query(check: str, schema: str, stream: str) -> sql.Composed:
    """One check's query for one side: only the schema and the stream name change."""
    return sql.SQL(CHECKS[check]).format(s=sql.Identifier(schema), st=sql.Literal(stream))


def repeated_keys(cur, check: str, query: sql.Composed) -> int:
    """Number of key values that occur more than once in one side's rows of a check."""
    cur.execute(sql.SQL("SELECT count(*) FROM (SELECT {k} FROM ({q}) x GROUP BY {k} "
                        "HAVING count(*) > 1) d").format(k=sql.SQL(KEYS[check]), q=query))
    return cur.fetchone()[0]


def main() -> int:
    """Compare every check's rows between the two sides. Exit code 0 only if all match."""
    parser = argparse.ArgumentParser(
        description="Do the Spark job and the poller store the same rows?")
    for side in ("a", "b"):
        parser.add_argument(f"{side}_schema", help=f"schema of side {side}")
        parser.add_argument(f"{side}_stream", help=f"stream name of side {side} in that schema")
    args = parser.parse_args()
    a_schema, a_stream = args.a_schema, args.a_stream
    b_schema, b_stream = args.b_schema, args.b_stream
    failed_checks = 0
    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute("SET TimeZone = 'UTC'")
        cur.execute(sql.SQL("""CREATE TEMP TABLE common AS
            SELECT file_name FROM {a}.batch_files WHERE stream_name = {a_stream}
            INTERSECT
            SELECT file_name FROM {b}.batch_files WHERE stream_name = {b_stream}""")
                    .format(a=sql.Identifier(a_schema), a_stream=sql.Literal(a_stream),
                            b=sql.Identifier(b_schema), b_stream=sql.Literal(b_stream)))
        cur.execute("SELECT count(*) FROM common")
        print(f"# files read by both: {cur.fetchone()[0]}")
        for check in CHECKS:
            query_a = side_query(check, a_schema, a_stream)
            query_b = side_query(check, b_schema, b_stream)
            repeats = {a_schema: repeated_keys(cur, check, query_a),
                       b_schema: repeated_keys(cur, check, query_b)}
            if any(repeats.values()):
                failed_checks += 1
                print(f"FAIL  {check}: key ({KEYS[check]}) not unique: repeated values "
                      f"{repeats}; not compared")
                continue
            cur.execute(sql.SQL("SELECT (SELECT count(*) FROM ({a}) x), "
                                "(SELECT count(*) FROM ({b}) y)")
                        .format(a=query_a, b=query_b))
            rows_a, rows_b = cur.fetchone()
            cur.execute(sql.SQL("({a}) EXCEPT ALL ({b})").format(a=query_a, b=query_b))
            only_a = cur.fetchall()
            cur.execute(sql.SQL("({b}) EXCEPT ALL ({a})").format(a=query_a, b=query_b))
            only_b = cur.fetchall()
            differing = len(only_a) + len(only_b)
            if differing:
                failed_checks += 1
            print(f"{'PASS' if differing == 0 else 'FAIL'}  {check}: {a_schema} {rows_a} rows, "
                  f"{b_schema} {rows_b} rows; only in {a_schema} {len(only_a)}, "
                  f"only in {b_schema} {len(only_b)}")
            for row in only_a[:EXAMPLES]:
                print(f"      only {a_schema}: {row}")
            for row in only_b[:EXAMPLES]:
                print(f"      only {b_schema}: {row}")
    print("# SAME ROWS" if not failed_checks else f"# {failed_checks} TABLE(S) DIFFER")
    return 0 if not failed_checks else 1


if __name__ == "__main__":
    sys.exit(main())
