"""Bridge from the raw purchase-like rows (D11) to the purchases the job stores.

Python standard library only, so it runs anywhere the files are (the Spark container or any
machine), reads nothing but the folder it is given, and writes nothing. It applies, row by
row, the same rules as the streaming job (jobs/kloudkart/normalise.py, transform.py, and the
K3 business key), and the same valuation as diagnose.py's D11 (price as plainly cast, quantity
as an integer, by currency), then prints every step between the two totals.

    python3 jobs/diagnosis/purchase_bridge.py <folder> [min_seq] [max_seq]

Values are in GHS: GHp (pesewas) / 100, as the job stores them (data_findings.md finding 1).
"""
import argparse
import csv
import datetime as dt
import os
import re
from collections import Counter, OrderedDict
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id", "category",
          "event_type", "quantity", "unit_price", "currency", "device", "city"]
DOCUMENTED = {",".join(HEADER), ",".join(HEADER + ["ab_variant"])}
FIELD_SPLIT = re.compile(r',(?=(?:[^"]*"[^"]*")*[^"]*$)')
NAME = re.compile(r"^events_(\d{6})_(\d{8}T\d{6})\.csv$")
EVENT_TYPES = {"view": "view", "pageview": "view", "productview": "view",
               "addtocart": "cart_add", "cartadd": "cart_add",
               "purchase": "purchase", "checkout": "purchase"}
CENT = Decimal("0.01")


def is_header(line):
    fields = [field.strip().strip('"').lower() for field in FIELD_SPLIT.split(line)]
    return "event_id" in fields and "event_time" in fields


def text(value):
    value = (value or "").strip()
    return value or None


def event_time(value):
    """normalise.event_time_utc: epoch ms, dd/MM/yyyy HH:mm, ISO with optional zone; else None."""
    raw = (value or "").strip()
    try:
        if re.fullmatch(r"\d{13}", raw):
            return dt.datetime.fromtimestamp(int(raw) / 1000, dt.timezone.utc)
        if re.fullmatch(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}", raw):
            return dt.datetime.strptime(raw, "%d/%m/%Y %H:%M").replace(tzinfo=dt.timezone.utc)
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?", raw):
            parsed = dt.datetime.fromisoformat(raw.replace("Z", "+00:00"))
            return (parsed.replace(tzinfo=dt.timezone.utc) if parsed.tzinfo is None
                    else parsed.astimezone(dt.timezone.utc))
    except ValueError:
        return None
    return None


def event_type(value):
    return EVENT_TYPES.get(re.sub(r"[^A-Za-z]", "", value or "").lower())


def category(value):
    return re.sub(r"\s+", " ", (value or "").strip().lower().replace("&", "and"))


def dec(raw):
    try:
        return Decimal(raw).quantize(CENT, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return None


def job_price(value):
    """normalise.price: strip a 'GHS ' prefix and thousands separators; null/N/A/blank -> None."""
    raw = re.sub(r"(?i)^GHS\s*", "", (value or "").strip()).replace(",", "")
    return None if raw.lower() in ("", "null", "n/a") else dec(raw)


def to_int(value):
    try:
        return int((value or "").strip())
    except ValueError:
        return None


def in_ghs(amount, currency):
    if amount is None:
        return None
    if currency == "GHS":
        return amount
    if currency == "GHp":
        return (amount / 100).quantize(CENT, rounding=ROUND_HALF_UP)
    return None


def files_in_landing_order(folder, first_seq, last_seq):
    files = []
    for name in os.listdir(folder):
        match = NAME.match(name)
        if match and first_seq <= int(match[1]) <= last_seq:
            files.append((os.path.getmtime(os.path.join(folder, name)), name))
    files.sort()  # landing order, as the job's DISTINCT ON keeps the first copy by landing
    return [name for _, name in files]


def purchase_like_rows(folder, names):
    """(D11's population: purchase-like rows with all 12 fields, in landing order; the number of
    purchase-like lines with fewer fields)."""
    rows, short_purchase_like = [], 0
    for name in names:
        with open(os.path.join(folder, name), encoding="utf-8") as source:
            lines = source.read().splitlines()
        bad_header = any(is_header(line) and line not in DOCUMENTED for line in lines if line.strip())
        for line in lines:
            if not line.strip() or is_header(line):
                continue
            field_count = len(FIELD_SPLIT.split(line))
            fields = next(csv.reader([line])) + [""] * 16
            row = dict(zip(HEADER, fields))
            if re.sub(r"[^A-Za-z]", "", row["event_type"]).lower() not in ("purchase", "checkout"):
                continue
            if field_count < len(HEADER):
                short_purchase_like += 1
                continue
            row["bad_header"] = bad_header
            rows.append(row)
    return rows, short_purchase_like


def d11_value(row):
    """The row's value as D11 reads it: try_cast(quantity AS INT) x the plainly cast price."""
    quantity = to_int(row["quantity"])
    raw_price = row["unit_price"].strip()
    price = dec(raw_price) if re.fullmatch(r"-?\d+(\.\d+)?", raw_price) else None
    if price is None or quantity is None:
        return None
    return in_ghs(price * quantity, row["currency"].strip())


def bridge(rows):
    """Apply the job's rules row by row. Returns (D11 total, steps: name -> (rows, GHS change),
    purchases stored, their value)."""
    steps = OrderedDict()

    def add(step, value):
        count, total = steps.get(step, (0, Decimal(0)))
        steps[step] = (count + 1, total + (value or Decimal(0)))

    d11_total = Decimal(0)
    seen = set()
    stored_count, stored_value = 0, Decimal(0)
    for row in rows:
        d11 = d11_value(row)
        d11_total += d11 or 0
        at = event_time(row["event_time"])
        quantity = to_int(row["quantity"])
        price = job_price(row["unit_price"])
        price_ghs = in_ghs(price, text(row["currency"]))
        if row["bad_header"]:
            add("quarantined: bad_header", -(d11 or 0))
            continue
        if at is None:
            add("quarantined: bad_event_time", -(d11 or 0))
            continue
        if (quantity or 0) < 1 or price_ghs is None:
            add("quarantined: bad_quantity_or_price", -(d11 or 0))
            continue
        job_value = (quantity * price_ghs).quantize(CENT)
        if d11 is None:
            add("price unreadable to D11's plain cast, read by the job", job_value)
        elif d11 != job_value:
            add("valued differently by D11 and the job", job_value - d11)
        key = (text(row["session_id"]), text(row["customer_id"]), text(row["product_id"]), at, "purchase",
               category(row["category"]), quantity, price, text(row["currency"]), text(row["device"]),
               text(row["city"]))
        if key in seen:
            add("same purchase already stored (K3): copy not counted", -job_value)
            continue
        seen.add(key)
        stored_count += 1
        stored_value += job_value
    return d11_total, steps, stored_count, stored_value


def main():
    parser = argparse.ArgumentParser(description="Bridge from D11's purchase-like rows to stored purchases")
    parser.add_argument("folder")
    parser.add_argument("min_seq", type=int, nargs="?", default=0, help="first file sequence number")
    parser.add_argument("max_seq", type=int, nargs="?", default=999999, help="last file sequence number")
    args = parser.parse_args()
    names = files_in_landing_order(args.folder, args.min_seq, args.max_seq)
    rows, short_purchase_like = purchase_like_rows(args.folder, names)
    d11_total, steps, stored_count, stored_value = bridge(rows)

    print(f"# purchase_bridge.py {args.folder} files {args.min_seq}-{args.max_seq}: {len(names)} files")
    print(f"# purchase-like lines with fewer than 12 fields (not in D11; quarantined as short_line): {short_purchase_like}")
    print(f"{'step':<62} {'rows':>6} {'GHS':>16}")
    print(f"{'D11: purchase-like rows with 12+ fields, value as D11 reads it':<62} {len(rows):>6} {d11_total:>16,.2f}")
    running_rows, running_value = len(rows), d11_total
    for step, (count, value_change) in steps.items():
        row_change = -count if ("quarantined" in step or "copy" in step) else 0
        running_rows += row_change
        running_value += value_change
        print(f"{'  ' + step:<62} {row_change:>+6} {value_change:>+16,.2f}")
    print(f"{'= purchases stored (events), quantity x price in GHS':<62} {stored_count:>6} {stored_value:>16,.2f}")
    print(f"# check: steps add up: rows {running_rows} = {stored_count}: {running_rows == stored_count}; "
          f"value {running_value:,.2f} = {stored_value:,.2f}: {running_value == stored_value}")

if __name__ == "__main__":
    main()
