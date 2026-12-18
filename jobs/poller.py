"""poller.py: the simpler design, for the "Is Spark justified?" comparison. Plain Python, no Spark.

    python3 /opt/kloudkart/jobs/poller.py --folder /opt/kloudkart/landing/p_x1 --schema p_x1 \
        --stream-name p_x1_v1 [--interval-seconds 5]

Every --interval-seconds it lists the folder, takes every events_*.csv the stream has not
stored yet (not in batch_files: no checkpoint, the database is the record), reads them, applies
the SAME rules as the Spark job (kloudkart/transform.py and normalise.py, ported line by line
below) and writes them with the SAME writer (kloudkart/writer.write_batch: one transaction per
batch, events ON CONFLICT DO NOTHING, scoreboard from RETURNING, ledger last). A crash mid-batch
rolls the transaction back; the next start sees those files as not stored and reads them again.

Its log lines match the Spark job's ("start:", "batch N: ...") so the same load harness,
probe, latency summary and reconciliation measure both. The rules must give the same rows as
Spark: jobs/tests/compare_engines.py checks every event key and quarantine reason on a feed
both engines read.
"""
import argparse
import csv
import datetime as dt
import hashlib
import os
import re
import sys
import time
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from kloudkart.writer import STAGE_COLUMNS, write_batch

import psycopg
from psycopg import sql

# ---- the contract (kloudkart/contract.py; Spark-free copies) -----------------------------
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]
DOCUMENTED_HEADERS = [",".join(HEADER), ",".join(HEADER + ["ab_variant"])]
FIELD_SPLIT = re.compile(r',(?=(?:[^"]*"[^"]*")*[^"]*$)')
_FIELD = r'(^|,)\s*"?{}"?\s*(,|$)'
HEADER_TEST = re.compile("(?i)" + _FIELD.format("event_id"))
HEADER_TEST_2 = re.compile("(?i)" + _FIELD.format("event_time"))
NULL_MARK = "<null>"
EVENT_TYPES = {
    "view": "view", "pageview": "view", "productview": "view",
    "addtocart": "cart_add", "cartadd": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}
JAVA_SPACE = re.compile(r"[ \t\n\x0b\f\r]+")      # Java regex \s, as Spark's regexp_replace
EPOCH_MS = re.compile(r"^\d{13}$")
DAY_FIRST = re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")
ISO = re.compile(r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?"
                 r"(Z|[+-]\d{2}:?\d{2})?$")
INT = re.compile(r"^[+-]?\d+$")
UTC = dt.timezone.utc


def log(msg: str) -> None:
    print(f"# {dt.datetime.now(UTC):%Y-%m-%dT%H:%M:%S.%fZ} {msg}", flush=True)


# ---- normalise.py, in Python ---------------------------------------------------------------
def strim(s):                      # Spark trim(): spaces only
    return None if s is None else s.strip(" ")


def text(s):
    t = strim(s)
    return t if t else None        # "" and NULL -> NULL


def event_type(s):
    if s is None:
        return None
    return EVENT_TYPES.get(re.sub(r"[^A-Za-z]", "", s).lower())


def event_time_utc(s):
    t = strim(s)
    if t is None:
        return None
    try:
        if EPOCH_MS.match(t):
            return dt.datetime.fromtimestamp(int(t) / 1000, UTC).replace(
                microsecond=(int(t) % 1000) * 1000)
        if DAY_FIRST.match(t):
            return dt.datetime.strptime(t, "%d/%m/%Y %H:%M").replace(tzinfo=UTC)
        m = ISO.match(t)
        if m:
            y, mo, d, h, mi, se, frac, zone = m.groups()
            micro = int((frac or "0")[:6].ljust(6, "0"))
            ts = dt.datetime(int(y), int(mo), int(d), int(h), int(mi), int(se), micro, UTC)
            if zone and zone != "Z":
                sign = 1 if zone[0] == "+" else -1
                z = zone[1:].replace(":", "")
                ts -= sign * dt.timedelta(hours=int(z[:2]), minutes=int(z[2:]))
            return ts
    except ValueError:             # impossible date or time: NULL, as try_cast / try_to_timestamp
        return None
    return None


def category(s):
    if s is None:
        return None
    return JAVA_SPACE.sub(" ", strim(s).lower().replace("&", "and"))


def price(s):
    t = strim(s)
    if t is None:
        return None
    t = re.sub(r",", "", re.sub(r"(?i)^GHS\s*", "", t))
    if t.lower() in ("", "null", "n/a"):
        return None
    try:
        d = Decimal(t.strip())
    except InvalidOperation:
        return None
    if not d.is_finite():
        return None
    d = d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return d if abs(d) < Decimal("1e10") else None     # decimal(12,2) overflow -> NULL


def quantity(s):
    t = strim(s)
    if t is None or not INT.match(t):
        return None
    v = int(t)
    return v if -2**31 <= v < 2**31 else None


def ts_text(ts):                   # date_format(..., 'yyyy-MM-dd HH:mm:ss.SSSSSS') + '+00'
    return None if ts is None else ts.strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"


def spark_string(v):
    """cast(... as string) as Spark writes it, for the business key."""
    if v is None:
        return NULL_MARK
    if isinstance(v, dt.datetime):
        s = v.strftime("%Y-%m-%d %H:%M:%S")
        if v.microsecond:
            s += ("." + f"{v.microsecond:06d}").rstrip("0")
        return s
    return str(v)


def business_key(*vals):
    return hashlib.sha256("\u0001".join(spark_string(v) for v in vals).encode()).hexdigest()


# ---- transform.prepare, in Python -----------------------------------------------------------
def read_lines(path):
    """Lines as Spark's text source gives them: split on \\n, \\r\\n or \\r, no empty last
    line after a final line break, bytes decoded as UTF-8 (bad bytes replaced)."""
    with open(path, "rb") as f:
        data = f.read().decode("utf-8", errors="replace")
    lines = re.split(r"\r\n|\r|\n", data)
    if lines and lines[-1] == "":
        lines.pop()
    return lines


def parse_fields(line):
    try:
        row = next(csv.reader([line]))
    except (csv.Error, StopIteration):
        row = []
    row = [None if f == "" else f for f in row]          # Spark CSV: empty field -> NULL
    return (row + [None] * len(HEADER))[:len(HEADER)]


def prepare_file(path, name, landed_at):
    lines = read_lines(path)
    kinds = []
    for v in lines:
        blank = strim(v) == ""
        header = (not blank) and bool(HEADER_TEST.search(v)) and bool(HEADER_TEST_2.search(v))
        kinds.append((blank, header))
    bad_header = any(h and v not in DOCUMENTED_HEADERS for v, (b, h) in zip(lines, kinds))
    landed_text = ts_text(landed_at)
    for v, (blank, header) in zip(lines, kinds):
        line_kind = "blank" if blank else "header" if header else "data"
        f = dict(zip(HEADER, parse_fields(v)))
        n_fields = len(FIELD_SPLIT.split(v))
        n = {"event_id": text(f["event_id"]), "session": text(f["session_id"]),
             "customer": text(f["customer_id"]), "product": text(f["product_id"]),
             "time": event_time_utc(f["event_time"]), "type": event_type(f["event_type"]),
             "category": category(f["category"]), "quantity": quantity(f["quantity"]),
             "price": price(f["unit_price"]), "currency": text(f["currency"]),
             "device": text(f["device"]), "city": text(f["city"])}
        price_ghs = (n["price"] if n["currency"] == "GHS"
                     else (n["price"] / 100).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                     if n["currency"] == "GHp" and n["price"] is not None else None)
        if bad_header:
            reason = "bad_header"
        elif n_fields < len(HEADER):
            reason = "short_line"
        elif n["time"] is None:
            reason = "bad_event_time"
        elif n["type"] is None:
            reason = "unknown_event_type"
        elif n["type"] == "purchase" and ((n["quantity"] or 0) < 1 or price_ghs is None):
            reason = "bad_quantity_or_price"
        else:
            reason = None
        kind = ("blank" if blank else "quarantine" if bad_header else "header" if header
                else "quarantine" if reason else "event")
        key = (business_key(n["session"], n["customer"], n["product"], n["time"], n["type"],
                            n["category"], n["quantity"], n["price"], n["currency"],
                            n["device"], n["city"]) if kind == "event" else None)
        s = lambda x: None if x is None else str(x)
        yield (line_kind, kind, reason if kind == "quarantine" else None, key, n["event_id"],
               n["session"], n["customer"], n["product"], ts_text(n["time"]), n["type"],
               n["category"], s(n["quantity"]), s(n["price"]), n["currency"], s(price_ghs),
               n["device"], n["city"], name, landed_text, v,
               hashlib.sha256(v.encode()).hexdigest())


# ---- the loop --------------------------------------------------------------------------------
def stored_files(schema, stream):
    with psycopg.connect() as conn:
        cur = conn.cursor()
        cur.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
        cur.execute("SELECT file_name FROM batch_files WHERE stream_name = %s", (stream,))
        files = {r[0] for r in cur.fetchall()}
        cur.execute("SELECT coalesce(max(batch_id), -1) FROM batch_ledger WHERE stream_name = %s",
                    (stream,))
        return files, cur.fetchone()[0]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--folder", default=os.environ.get("LANDING_DIR"))
    ap.add_argument("--schema", default="shopper")
    ap.add_argument("--stream-name", required=True)
    ap.add_argument("--interval-seconds", type=float, default=5.0)
    ap.add_argument("--once", action="store_true", help="one pass, then exit (tests)")
    args = ap.parse_args()
    folder = args.folder.rstrip("/")
    done, last_batch = stored_files(args.schema, args.stream_name)
    batch_id = last_batch + 1
    log(f"start: folder={folder} schema={args.schema} stream={args.stream_name} "
        f"interval={args.interval_seconds:g}s engine=python-poller")
    while True:
        tick = time.monotonic()
        new = []
        with os.scandir(folder) as it:
            for e in it:
                if (e.is_file() and e.name.startswith("events_") and e.name.endswith(".csv")
                        and e.name not in done):
                    ms = e.stat().st_mtime_ns // 1_000_000       # Spark keeps milliseconds
                    new.append((e.name, e.path,
                                dt.datetime.fromtimestamp(ms // 1000, UTC).replace(
                                    microsecond=(ms % 1000) * 1000)))
        if new:
            new.sort()
            started = dt.datetime.now(UTC)
            t0 = time.monotonic()
            rows = (r for name, path, landed in new for r in prepare_file(path, name, landed))
            res = write_batch(args.schema, args.stream_name, batch_id, rows, started)
            done.update(name for name, _, _ in new)
            oldest = (res["committed_at"] - res["first_landed_at"]).total_seconds()
            log(f"batch {batch_id}: files={res['files']} lines={res['lines']} "
                f"data={res['data_lines']} keyed={res['keyed_rows']} "
                f"new_events={res['new_events']} new_sources={res['new_sources']} "
                f"quarantined={res['quarantined_lines']} scoreboard_cells={res['scoreboard_cells']} "
                f"took={time.monotonic() - t0:.2f}s oldest_landed_to_commit={oldest:.2f}s")
            batch_id += 1
        if args.once:
            return 0
        time.sleep(max(0.0, args.interval_seconds - (time.monotonic() - tick)))


assert len(STAGE_COLUMNS) == 21, "poller rows follow writer.STAGE_COLUMNS"

if __name__ == "__main__":
    sys.exit(main())
