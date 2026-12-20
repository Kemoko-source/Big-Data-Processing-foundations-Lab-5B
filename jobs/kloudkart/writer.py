"""Write one prepared micro-batch to PostgreSQL in one transaction (ADR-001).

Order inside the transaction:
  1. COPY the batch's rows into a temporary stage table
  2. events:        INSERT ... ON CONFLICT (event_key) DO NOTHING RETURNING the new rows
  3. scoreboard:    raised only from step 2's RETURNING, so an event already stored (a
                    re-upload, a repeat, a re-run batch) never raises a count
  4. event_sources, quarantine, batch_files: ON CONFLICT DO NOTHING
  5. batch_ledger:  written last
  COMMIT
All of it commits or none of it does. Spark's foreachBatch is at-least-once (a batch can run
again after a crash); is_committed() lets the job skip a batch the ledger already has, and
the ON CONFLICT clauses make a repeat harmless even without that check.
Connection details come from the PG* environment variables (libpq), never from code.
"""
import datetime as dt

import psycopg
from psycopg import sql

from kloudkart.columns import STAGE_COLUMNS
from kloudkart.feed_contract import BLANK_CATEGORY

STAGE_COLUMN_LIST = sql.SQL(", ").join(map(sql.Identifier, STAGE_COLUMNS))
STAGE_DDL = sql.SQL("CREATE TEMP TABLE stage ({}) ON COMMIT DROP").format(
    sql.SQL(", ").join(sql.SQL("{} text").format(sql.Identifier(column))
                       for column in STAGE_COLUMNS))
STAGE_COPY = sql.SQL("COPY stage ({}) FROM STDIN").format(STAGE_COLUMN_LIST)

INSERT_EVENTS_AND_SCOREBOARD = """
WITH firsts AS (            -- one row per key in this batch: from the earliest-landed file
                            -- (then file name); within that file, the row whose text sorts
                            -- first (the stage has no line number, so not the first by position)
    SELECT DISTINCT ON (event_key) *
    FROM stage WHERE kind = 'event'
    ORDER BY event_key, landed_at, file_name, line
), new_events AS (
    INSERT INTO events (event_key, event_id, session_id, customer_id, product_id, event_time,
                        event_type, category, quantity, unit_price, currency, price_ghs,
                        device, city, stream_name, batch_id, file_name, landed_at)
    SELECT event_key, coalesce(event_id, ''), session_id, customer_id, product_id,
           event_time::timestamptz, event_type, category, quantity::integer,
           unit_price::numeric, currency, price_ghs::numeric, device, city,
           %(stream)s, %(batch)s, file_name, landed_at::timestamptz
    FROM firsts
    ON CONFLICT (event_key) DO NOTHING
    RETURNING category, event_time, event_type
), board AS (
    INSERT INTO scoreboard AS s (category, minute, views, cart_adds, purchases)
    SELECT coalesce(nullif(category, ''), %(blank)s),   -- as kloudkart/recount.py
           date_trunc('minute', event_time, 'UTC'),
           count(*) FILTER (WHERE event_type = 'view'),
           count(*) FILTER (WHERE event_type = 'cart_add'),
           count(*) FILTER (WHERE event_type = 'purchase')
    FROM new_events
    GROUP BY 1, 2
    ON CONFLICT (category, minute) DO UPDATE
        SET views      = s.views + EXCLUDED.views,
            cart_adds  = s.cart_adds + EXCLUDED.cart_adds,
            purchases  = s.purchases + EXCLUDED.purchases,
            updated_at = clock_timestamp()
    RETURNING 1
)
SELECT (SELECT count(*) FROM new_events), (SELECT count(*) FROM board)
"""

INSERT_SOURCES = """
INSERT INTO event_sources (file_name, event_key, event_id, copies, line, stream_name, batch_id,
                           landed_at)
SELECT file_name, event_key, coalesce(event_id, ''), count(*), min(line), %(stream)s,
       %(batch)s, min(landed_at)::timestamptz
FROM stage WHERE kind = 'event'
GROUP BY file_name, event_key, coalesce(event_id, '')
ON CONFLICT DO NOTHING
"""

INSERT_QUARANTINE = """
INSERT INTO quarantine (file_name, line_sha256, line, reason, copies, stream_name, batch_id,
                        landed_at)
SELECT file_name, line_sha256, min(line), min(reason), count(*), %(stream)s, %(batch)s,
       min(landed_at)::timestamptz
FROM stage WHERE kind = 'quarantine'
GROUP BY file_name, line_sha256
ON CONFLICT DO NOTHING
"""

INSERT_FILES = """
INSERT INTO batch_files (stream_name, file_name, batch_id, landed_at, lines, blank_lines,
                         header_lines, data_lines)
SELECT %(stream)s, file_name, %(batch)s, min(landed_at)::timestamptz, count(*),
       count(*) FILTER (WHERE line_kind = 'blank'), count(*) FILTER (WHERE line_kind = 'header'),
       count(*) FILTER (WHERE line_kind = 'data')
FROM stage
GROUP BY file_name
ON CONFLICT DO NOTHING
"""

INSERT_LEDGER = """
INSERT INTO batch_ledger (stream_name, batch_id, files, lines, data_lines, keyed_rows,
                          new_events, new_sources, quarantined_lines, first_landed_at,
                          last_landed_at, started_at)
SELECT %(stream)s, %(batch)s, count(DISTINCT file_name), count(*),
       count(*) FILTER (WHERE line_kind = 'data'),
       count(*) FILTER (WHERE kind = 'event'), %(new_events)s, %(new_sources)s,
       count(*) FILTER (WHERE kind = 'quarantine'),
       min(landed_at::timestamptz), max(landed_at::timestamptz), %(started)s
FROM stage
RETURNING files, lines, data_lines, keyed_rows, quarantined_lines, first_landed_at,
          last_landed_at, committed_at
"""


def _begin(conn, schema: str):
    """A cursor on a new transaction with the schema and UTC set for this transaction only."""
    cur = conn.cursor()
    cur.execute(sql.SQL("SET LOCAL search_path = {}").format(sql.Identifier(schema)))
    cur.execute("SET LOCAL TimeZone = 'UTC'")   # timestamps to and from text in UTC
    return cur


def is_committed(schema: str, stream: str, batch_id: int) -> bool:
    """True if batch_ledger already has this batch of this stream (it committed before)."""
    with psycopg.connect() as conn:
        cur = _begin(conn, schema)
        cur.execute("SELECT 1 FROM batch_ledger WHERE stream_name = %(stream)s "
                    "AND batch_id = %(batch)s", {"stream": stream, "batch": batch_id})
        return cur.fetchone() is not None


def ledger_has_stream(schema: str, stream: str) -> bool:
    """True if any batch of this stream is already committed (used at start-up)."""
    with psycopg.connect() as conn:
        cur = _begin(conn, schema)
        cur.execute("SELECT 1 FROM batch_ledger WHERE stream_name = %(stream)s LIMIT 1",
                    {"stream": stream})
        return cur.fetchone() is not None


def batch_log_message(batch_id: int, result: dict, took_s: float) -> str:
    """The 'batch N: files=... took=...s oldest_landed_to_commit=...' log message for one
    write_batch result; the Spark job and the poller both log it (via clock.log_line), and the
    load harness, latency summary and per-file cost tools parse it: do not change the format.
    oldest_landed_to_commit is n/a when every new file was empty (first_landed_at is NULL)."""
    oldest = ((result["committed_at"] - result["first_landed_at"]).total_seconds()
              if result["first_landed_at"] else None)
    return (f"batch {batch_id}: files={result['files']} lines={result['lines']} "
            f"data={result['data_lines']} keyed={result['keyed_rows']} "
            f"new_events={result['new_events']} new_sources={result['new_sources']} "
            f"quarantined={result['quarantined_lines']} "
            f"scoreboard_cells={result['scoreboard_cells']} "
            f"took={took_s:.2f}s oldest_landed_to_commit="
            f"{'n/a' if oldest is None else f'{oldest:.2f}s'}")


def write_batch(schema: str, stream: str, batch_id: int, rows, started_at: dt.datetime) -> dict:
    """rows: an iterable of tuples in STAGE_COLUMNS order (all text or None)."""
    params = {"stream": stream, "batch": batch_id, "blank": BLANK_CATEGORY}
    with psycopg.connect() as conn:           # one transaction; commits on a clean exit
        cur = _begin(conn, schema)
        cur.execute(STAGE_DDL)
        with cur.copy(STAGE_COPY) as copy:
            for row in rows:
                copy.write_row(row)
        cur.execute(INSERT_EVENTS_AND_SCOREBOARD, params)
        new_events, board_rows = cur.fetchone()
        cur.execute(INSERT_SOURCES, params)
        new_sources = cur.rowcount
        cur.execute(INSERT_QUARANTINE, params)
        new_quarantine = cur.rowcount
        cur.execute(INSERT_FILES, params)
        cur.execute(INSERT_LEDGER, {**params, "new_events": new_events,
                                    "new_sources": new_sources, "started": started_at})
        (files, lines, data_lines, keyed, quarantined, first_landed, last_landed,
         committed_at) = cur.fetchone()
    return {"files": files, "lines": lines, "data_lines": data_lines, "keyed_rows": keyed,
            "new_events": new_events, "new_sources": new_sources,
            "quarantined_lines": quarantined, "new_quarantine_rows": new_quarantine,
            "scoreboard_cells": board_rows, "first_landed_at": first_landed,
            "last_landed_at": last_landed, "committed_at": committed_at}
