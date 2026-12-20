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
    trimmed = strim(s)
    return trimmed if trimmed else None        # "" and NULL -> NULL


def event_type(s):
    if s is None:
        return None
    return EVENT_TYPES.get(re.sub(r"[^A-Za-z]", "", s).lower())


def event_time_utc(s):
    trimmed = strim(s)
    if trimmed is None:
        return None
    try:
        if EPOCH_MS.match(trimmed):
            return dt.datetime.fromtimestamp(int(trimmed) / 1000, UTC).replace(
                microsecond=(int(trimmed) % 1000) * 1000)
        if DAY_FIRST.match(trimmed):
            return dt.datetime.strptime(trimmed, "%d/%m/%Y %H:%M").replace(tzinfo=UTC)
        iso_match = ISO.match(trimmed)
        if iso_match:
            year, month, day, hour, minute, second, frac, zone = iso_match.groups()
            micro = int((frac or "0")[:6].ljust(6, "0"))
            ts = dt.datetime(int(year), int(month), int(day), int(hour), int(minute), int(second), micro, UTC)
            if zone and zone != "Z":
                sign = 1 if zone[0] == "+" else -1
                offset = zone[1:].replace(":", "")
                ts -= sign * dt.timedelta(hours=int(offset[:2]), minutes=int(offset[2:]))
            return ts
    except ValueError:             # impossible date or time: NULL, as try_cast / try_to_timestamp
        return None
    return None


def category(s):
    if s is None:
        return None
    return JAVA_SPACE.sub(" ", strim(s).lower().replace("&", "and"))


def price(s):
    trimmed = strim(s)
    if trimmed is None:
        return None
    trimmed = re.sub(r",", "", re.sub(r"(?i)^GHS\s*", "", trimmed))
    if trimmed.lower() in ("", "null", "n/a"):
        return None
    try:
        amount = Decimal(trimmed.strip())
    except InvalidOperation:
        return None
    if not amount.is_finite():
        return None
    amount = amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return amount if abs(amount) < Decimal("1e10") else None     # decimal(12,2) overflow -> NULL


def quantity(s):
    trimmed = strim(s)
    if trimmed is None or not INT.match(trimmed):
        return None
    value = int(trimmed)
    return value if -2**31 <= value < 2**31 else None


def ts_text(ts):                   # date_format(..., 'yyyy-MM-dd HH:mm:ss.SSSSSS') + '+00'
    return None if ts is None else ts.strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"


def spark_string(value):
    """cast(... as string) as Spark writes it, for the business key."""
    if value is None:
        return NULL_MARK
    if isinstance(value, dt.datetime):
        text_value = value.strftime("%Y-%m-%d %H:%M:%S")
        if value.microsecond:
            text_value += ("." + f"{value.microsecond:06d}").rstrip("0")
        return text_value
    return str(value)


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


def as_text(value):
    return None if value is None else str(value)


def prepare_file(path, name, landed_at):
    """One stage row per line, as a tuple in writer.STAGE_COLUMNS order."""
    lines = read_lines(path)
    kinds = []
    for line in lines:
        blank = strim(line) == ""
        header = (not blank) and bool(HEADER_TEST.search(line)) and bool(HEADER_TEST_2.search(line))
        kinds.append((blank, header))
    bad_header = any(header and line not in DOCUMENTED_HEADERS for line, (_, header) in zip(lines, kinds))
    landed_text = ts_text(landed_at)
    for line, (blank, header) in zip(lines, kinds):
        line_kind = "blank" if blank else "header" if header else "data"
        fields = dict(zip(HEADER, parse_fields(line)))
        field_count = len(FIELD_SPLIT.split(line))
        clean = {"event_id": text(fields["event_id"]), "session": text(fields["session_id"]),
                 "customer": text(fields["customer_id"]), "product": text(fields["product_id"]),
                 "time": event_time_utc(fields["event_time"]), "type": event_type(fields["event_type"]),
                 "category": category(fields["category"]), "quantity": quantity(fields["quantity"]),
                 "price": price(fields["unit_price"]), "currency": text(fields["currency"]),
                 "device": text(fields["device"]), "city": text(fields["city"])}
        price_ghs = (clean["price"] if clean["currency"] == "GHS"
                     else (clean["price"] / 100).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                     if clean["currency"] == "GHp" and clean["price"] is not None else None)
        if bad_header:
            reason = "bad_header"
        elif field_count < len(HEADER):
            reason = "short_line"
        elif clean["time"] is None:
            reason = "bad_event_time"
        elif clean["type"] is None:
            reason = "unknown_event_type"
        elif clean["type"] == "purchase" and ((clean["quantity"] or 0) < 1 or price_ghs is None):
            reason = "bad_quantity_or_price"
        else:
            reason = None
        kind = ("blank" if blank else "quarantine" if bad_header else "header" if header
                else "quarantine" if reason else "event")
        key = (business_key(clean["session"], clean["customer"], clean["product"], clean["time"],
                            clean["type"], clean["category"], clean["quantity"], clean["price"],
                            clean["currency"], clean["device"], clean["city"]) if kind == "event" else None)
        stage_row = {
            "line_kind": line_kind, "kind": kind, "reason": reason if kind == "quarantine" else None,
            "event_key": key, "event_id": clean["event_id"], "session_id": clean["session"],
            "customer_id": clean["customer"], "product_id": clean["product"],
            "event_time": ts_text(clean["time"]), "event_type": clean["type"],
            "category": clean["category"], "quantity": as_text(clean["quantity"]),
            "unit_price": as_text(clean["price"]), "currency": clean["currency"],
            "price_ghs": as_text(price_ghs), "device": clean["device"], "city": clean["city"],
            "file_name": name, "landed_at": landed_text, "line": line,
            "line_sha256": hashlib.sha256(line.encode()).hexdigest()}
        yield tuple(stage_row[column] for column in STAGE_COLUMNS)   # KeyError if the two drift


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
        with os.scandir(folder) as entries:
            for entry in entries:
                if (entry.is_file() and entry.name.startswith("events_") and entry.name.endswith(".csv")
                        and entry.name not in done):
                    landed_ms = entry.stat().st_mtime_ns // 1_000_000       # Spark keeps milliseconds
                    new.append((entry.name, entry.path,
                                dt.datetime.fromtimestamp(landed_ms // 1000, UTC).replace(
                                    microsecond=(landed_ms % 1000) * 1000)))
        if new:
            new.sort()
            started = dt.datetime.now(UTC)
            batch_started = time.monotonic()
            rows = (r for name, path, landed in new for r in prepare_file(path, name, landed))
            batch_result = write_batch(args.schema, args.stream_name, batch_id, rows, started)
            done.update(name for name, _, _ in new)
            oldest = (batch_result["committed_at"] - batch_result["first_landed_at"]).total_seconds()
            log(f"batch {batch_id}: files={batch_result['files']} lines={batch_result['lines']} "
                f"data={batch_result['data_lines']} keyed={batch_result['keyed_rows']} "
                f"new_events={batch_result['new_events']} new_sources={batch_result['new_sources']} "
                f"quarantined={batch_result['quarantined_lines']} scoreboard_cells={batch_result['scoreboard_cells']} "
                f"took={time.monotonic() - batch_started:.2f}s oldest_landed_to_commit={oldest:.2f}s")
            batch_id += 1
        if args.once:
            return 0
        time.sleep(max(0.0, args.interval_seconds - (time.monotonic() - tick)))


if __name__ == "__main__":
    sys.exit(main())
