"""compare_engines.py <spark_schema> <spark_stream> <poller_schema> <poller_stream>: do the Spark
job and the plain-Python poller store exactly the same rows from the same files?

    python3 /opt/kloudkart/jobs/tests/compare_engines.py test_root test_root_v1 test_poller test_poller_v1

Compared, restricted to the files both streams read (by file name):
  batch_files    lines, blank, header and data lines per file
  events         every event key, and every stored column of each event
  event_sources  (file, key, event_id, copies)
  quarantine     (file, line hash, reason, copies)
  scoreboard     every (category, minute) cell, recounted from each engine's events of those files
Prints the number of differences per table (and up to 5 examples). Exit code 0 only if none.
Read-only.
"""
import argparse
import sys

import psycopg

CHECKS = {
    "batch_files": """
        SELECT file_name, lines, blank_lines, header_lines, data_lines FROM {s}.batch_files
        WHERE stream_name = %(st)s AND file_name IN (SELECT file_name FROM common)""",
    "events": """
        SELECT event_key, event_time, event_type, category, quantity, unit_price, currency,
               price_ghs, session_id, customer_id, product_id, device, city
        FROM {s}.events WHERE event_key IN (
            SELECT event_key FROM {s}.event_sources WHERE file_name IN (SELECT file_name FROM common))""",
    "event_sources": """
        SELECT file_name, event_key, event_id, copies FROM {s}.event_sources
        WHERE file_name IN (SELECT file_name FROM common)""",
    "quarantine": """
        SELECT file_name, line_sha256, reason, copies FROM {s}.quarantine
        WHERE file_name IN (SELECT file_name FROM common)""",
    "scoreboard_recount": """
        SELECT coalesce(category, '(blank)'), date_trunc('minute', event_time),
               count(*) FILTER (WHERE event_type = 'view'),
               count(*) FILTER (WHERE event_type = 'cart_add'),
               count(*) FILTER (WHERE event_type = 'purchase')
        FROM {s}.events WHERE event_key IN (
            SELECT event_key FROM {s}.event_sources WHERE file_name IN (SELECT file_name FROM common))
        GROUP BY 1, 2""",
}


def main() -> int:
    parser = argparse.ArgumentParser(description="Do the Spark job and the poller store the same rows?")
    for side in ("a", "b"):
        parser.add_argument(f"{side}_schema")
        parser.add_argument(f"{side}_stream")
    args = parser.parse_args()
    a_schema, a_stream, b_schema, b_stream = args.a_schema, args.a_stream, args.b_schema, args.b_stream
    fails = 0
    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute("SET TimeZone = 'UTC'")
        cur.execute(f"""CREATE TEMP TABLE common AS
            SELECT file_name FROM "{a_schema}".batch_files WHERE stream_name = %s
            INTERSECT
            SELECT file_name FROM "{b_schema}".batch_files WHERE stream_name = %s""",
                    (a_stream, b_stream))
        cur.execute("SELECT count(*) FROM common")
        print(f"# files read by both: {cur.fetchone()[0]}")
        params = {"a": a_stream, "b": b_stream}
        for name, q in CHECKS.items():
            # each side reads its own schema, and (batch_files) its own stream name
            qa = q.format(s=f'"{a_schema}"').replace("%(st)s", "%(a)s")
            qb = q.format(s=f'"{b_schema}"').replace("%(st)s", "%(b)s")
            cur.execute(f"SELECT (SELECT count(*) FROM ({qa}) x), (SELECT count(*) FROM ({qb}) y)",
                        params)
            na, nb = cur.fetchone()
            cur.execute(f"({qa}) EXCEPT ALL ({qb})", params)
            only_a = cur.fetchall()
            cur.execute(f"({qb}) EXCEPT ALL ({qa})", params)
            only_b = cur.fetchall()
            bad = len(only_a) + len(only_b)
            fails += bad > 0
            print(f"{'PASS' if bad == 0 else 'FAIL'}  {name}: {a_schema} {na} rows, {b_schema} {nb} "
                  f"rows; only in {a_schema} {len(only_a)}, only in {b_schema} {len(only_b)}")
            for r in (only_a[:5] if only_a else []):
                print(f"      only {a_schema}: {r}")
            for r in (only_b[:5] if only_b else []):
                print(f"      only {b_schema}: {r}")
    print("# SAME ROWS" if not fails else f"# {fails} TABLE(S) DIFFER")
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
