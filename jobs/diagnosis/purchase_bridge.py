"""Bridge from the raw purchase-like rows (D11) to the purchases the job stores.

Python standard library only, so it runs anywhere the files are (the Spark container or any
machine), reads nothing but the folder it is given, and writes nothing. It applies, row by
row, the same rules as the streaming job (jobs/kloudkart/normalise.py, transform.py, and the
K3 business key), and the same valuation as diagnose.py's D11 (price as plainly cast, quantity
as an integer, by currency), then prints every step between the two totals.

    python3 jobs/diagnosis/purchase_bridge.py <folder> [min_seq] [max_seq]

Values are in GHS: GHp (pesewas) / 100, as the job stores them (data_findings.md finding 1).
"""
import csv
import datetime as dt
import os
import re
import sys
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
    f = [x.strip().strip('"').lower() for x in FIELD_SPLIT.split(line)]
    return "event_id" in f and "event_time" in f


def text(v):
    v = (v or "").strip()
    return v or None


def event_time(v):
    """normalise.event_time_utc: epoch ms, dd/MM/yyyy HH:mm, ISO with optional zone; else None."""
    t = (v or "").strip()
    try:
        if re.fullmatch(r"\d{13}", t):
            return dt.datetime.fromtimestamp(int(t) / 1000, dt.timezone.utc)
        if re.fullmatch(r"\d{2}/\d{2}/\d{4} \d{2}:\d{2}", t):
            return dt.datetime.strptime(t, "%d/%m/%Y %H:%M").replace(tzinfo=dt.timezone.utc)
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?(Z|[+-]\d{2}:?\d{2})?", t):
            x = dt.datetime.fromisoformat(t.replace("Z", "+00:00"))
            return x.replace(tzinfo=dt.timezone.utc) if x.tzinfo is None else x.astimezone(dt.timezone.utc)
    except ValueError:
        return None
    return None


def event_type(v):
    return EVENT_TYPES.get(re.sub(r"[^A-Za-z]", "", v or "").lower())


def category(v):
    return re.sub(r"\s+", " ", (v or "").strip().lower().replace("&", "and"))


def dec(s):
    try:
        return Decimal(s).quantize(CENT, rounding=ROUND_HALF_UP)
    except (InvalidOperation, ValueError):
        return None


def job_price(v):
    """normalise.price: strip a 'GHS ' prefix and thousands separators; null/N/A/blank -> None."""
    s = re.sub(r"(?i)^GHS\s*", "", (v or "").strip()).replace(",", "")
    return None if s.lower() in ("", "null", "n/a") else dec(s)


def to_int(v):
    try:
        return int((v or "").strip())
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


def main():
    folder = sys.argv[1]
    lo = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    hi = int(sys.argv[3]) if len(sys.argv) > 3 else 999999
    files = []
    for name in os.listdir(folder):
        m = NAME.match(name)
        if m and lo <= int(m.group(1)) <= hi:
            files.append((os.path.getmtime(os.path.join(folder, name)), name))
    files.sort()  # landing order, as the job's DISTINCT ON keeps the first copy by landing

    rows = []  # purchase-like full rows (D11's population), in landing order
    short_purchase_like = 0
    for _, name in files:
        lines = open(os.path.join(folder, name), encoding="utf-8").read().splitlines()
        bad_header = any(is_header(l) and l not in DOCUMENTED for l in lines if l.strip())
        for line in lines:
            if not line.strip() or is_header(line):
                continue
            n_fields = len(FIELD_SPLIT.split(line))
            f = next(csv.reader([line])) + [""] * 16
            r = dict(zip(HEADER, f))
            if re.sub(r"[^A-Za-z]", "", r["event_type"]).lower() not in ("purchase", "checkout"):
                continue
            if n_fields < len(HEADER):
                short_purchase_like += 1
                continue
            r["bad_header"] = bad_header
            rows.append(r)

    steps = OrderedDict()

    def add(step, value):
        n, v = steps.get(step, (0, Decimal(0)))
        steps[step] = (n + 1, v + (value or Decimal(0)))

    d11_total = Decimal(0)
    seen = set()
    stored_n, stored_v = 0, Decimal(0)
    for r in rows:
        qty_raw = to_int(r["quantity"])            # D11: try_cast(quantity AS INT)
        price_raw = dec(r["unit_price"].strip()) if re.fullmatch(r"-?\d+(\.\d+)?", r["unit_price"].strip()) else None
        cur = r["currency"].strip()
        d11 = in_ghs(price_raw * qty_raw, cur) if (price_raw is not None and qty_raw is not None) else None
        d11_total += d11 or 0

        t = event_time(r["event_time"])
        qty = qty_raw
        price = job_price(r["unit_price"])
        p_ghs = in_ghs(price, text(r["currency"]))
        if r["bad_header"]:
            add("quarantined: bad_header", -(d11 or 0)); continue
        if t is None:
            add("quarantined: bad_event_time", -(d11 or 0)); continue
        if (qty or 0) < 1 or p_ghs is None:
            add("quarantined: bad_quantity_or_price", -(d11 or 0)); continue
        job_value = (qty * p_ghs).quantize(CENT)
        if d11 is None:
            add("price unreadable to D11's plain cast, read by the job", job_value)
        elif d11 != job_value:
            add("valued differently by D11 and the job", job_value - d11)
        key = (text(r["session_id"]), text(r["customer_id"]), text(r["product_id"]), t, "purchase",
               category(r["category"]), qty, price, text(r["currency"]), text(r["device"]), text(r["city"]))
        if key in seen:
            add("same purchase already stored (K3): copy not counted", -job_value); continue
        seen.add(key)
        stored_n += 1
        stored_v += job_value

    print(f"# purchase_bridge.py {folder} files {lo}-{hi}: {len(files)} files")
    print(f"# purchase-like lines with fewer than 12 fields (not in D11; quarantined as short_line): {short_purchase_like}")
    print(f"{'step':<62} {'rows':>6} {'GHS':>16}")
    print(f"{'D11: purchase-like rows with 12+ fields, value as D11 reads it':<62} {len(rows):>6} {d11_total:>16,.2f}")
    n, v = len(rows), d11_total
    for step, (k, val) in steps.items():
        dn = -k if ("quarantined" in step or "copy" in step) else 0
        n += dn; v += val
        print(f"{'  ' + step:<62} {dn:>+6} {val:>+16,.2f}")
    print(f"{'= purchases stored (events), quantity x price in GHS':<62} {stored_n:>6} {stored_v:>16,.2f}")
    print(f"# check: steps add up: rows {n} = {stored_n}: {n == stored_n}; value {v:,.2f} = {stored_v:,.2f}: {v == stored_v}")


if __name__ == "__main__":
    main()
