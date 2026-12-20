"""purchase_bridge.py <folder> [min_seq] [max_seq]: the bridge from the raw purchase-like rows
(D11) to the purchases the job stores, step by step.

    cd jobs && python -m diagnosis.purchase_bridge ../landing/live 2 400

No Spark and no database: plain Python 3.10+ and the job's own rules in plain Python
(kloudkart/plain_rules.py, the functions the poller uses, which compare_engines.py checks give
the same rows as the Spark job). It reads only the folder it is given and writes nothing. It
values each row twice: as diagnose.py's D11 does (try_cast of the quantity to INT times the
price cast plainly to DECIMAL(12,2), by currency) and as the job does (normalised price, GHp
divided by 100), then prints every step between the two totals.

Values are in GHS: GHp (pesewas) / 100, as the job stores them (data_findings.md finding 1).
Exit code 0 if the steps add up to the stored total, 1 if not.
"""
import argparse
import os
import re
import sys
from decimal import ROUND_HALF_UP, Decimal
from typing import NamedTuple

from kloudkart import plain_rules as rules
from kloudkart.feed_contract import FILE_NAME_PATTERN, HEADER, LAST_SEQ

FILE_NAME = re.compile(FILE_NAME_PATTERN, re.ASCII)
PURCHASE_LIKE = ("purchase", "checkout")    # D11's types: letters only, lower case
PLAIN_NUMBER = re.compile(r"^-?\d+(\.\d+)?$", re.ASCII)   # D11's plain cast reads only these
STEP_WIDTH = 62


class Bridge(NamedTuple):
    """What bridge() returns: D11's total, the steps by name (in the order first met), and the
    purchases the job stores with their value."""
    d11_total: Decimal
    steps: dict
    stored_count: int
    stored_value: Decimal


class Step:
    """One step of the bridge: rows it affects and the GHS it adds or removes."""

    def __init__(self, removes_rows: bool):
        """A step with no rows yet; removes_rows: True if its rows leave the count."""
        self.removes_rows = removes_rows
        self.rows = 0
        self.value = Decimal(0)

    def add(self, value) -> None:
        """Count one row and its GHS (None counts as zero)."""
        self.rows += 1
        self.value += value or Decimal(0)

    @property
    def row_change(self) -> int:
        """Rows this step removes from the running count (negative), or 0."""
        return -self.rows if self.removes_rows else 0


def files_in_landing_order(folder, first_seq, last_seq):
    """The run's feed files, oldest landing first (the job keeps the first copy by landing)."""
    files = []
    for name in os.listdir(folder):
        match = FILE_NAME.match(name)
        if match and first_seq <= int(match[1]) <= last_seq:
            files.append((os.path.getmtime(os.path.join(folder, name)), name))
    files.sort()
    return [name for _, name in files]


def letters_lower(value):
    """event_type as D11 groups it: letters only, lower case (the job's key before it is
    mapped through EVENT_TYPES; plain_rules.NOT_A_LETTER is the job's own pattern)."""
    return rules.NOT_A_LETTER.sub("", value or "").lower()


def purchase_like_rows(folder, names):
    """D11's population: purchase-like rows with all 12 fields, in landing order, each with
    its file's bad-header flag; and the number of purchase-like lines with fewer fields."""
    rows, short_purchase_like = [], 0
    for name in names:
        lines = rules.read_lines(os.path.join(folder, name))
        bad_header = rules.has_bad_header(lines)
        for line in lines:
            if rules.is_blank(line) or rules.is_header(line):
                continue
            row = dict(zip(HEADER, rules.parse_fields(line)))
            if letters_lower(row["event_type"]) not in PURCHASE_LIKE:
                continue
            if rules.field_count(line) < len(HEADER):
                short_purchase_like += 1
                continue
            row["bad_header"] = bad_header
            rows.append(row)
    return rows, short_purchase_like


def d11_value(row):
    """The row's value as D11 reads it: try_cast(quantity AS INT) x the plainly cast price,
    in GHS. None when either cannot be read."""
    quantity = rules.quantity(row["quantity"])
    raw_price = rules.strim(row["unit_price"]) or ""
    price = rules.decimal_12_2(raw_price) if PLAIN_NUMBER.match(raw_price) else None
    if price is None or quantity is None:
        return None
    return rules.in_ghs(price * quantity, rules.text(row["currency"]))


def bridge(rows) -> Bridge:
    """Apply the job's rules row by row and record every step between D11 and the store."""
    steps = {}

    def add(name, removes_rows, value):
        """Count one row under the named step (created the first time it is met)."""
        steps.setdefault(name, Step(removes_rows)).add(value)

    d11_total = Decimal(0)
    seen_keys = set()
    stored_count, stored_value = 0, Decimal(0)
    for row in rows:
        d11 = d11_value(row)
        d11_total += d11 or 0
        clean = rules.clean_fields(row)
        price_ghs = rules.in_ghs(clean["price"], clean["currency"])
        if row["bad_header"]:
            add("quarantined: bad_header", True, -(d11 or 0))
            continue
        if clean["time"] is None:
            add("quarantined: bad_event_time", True, -(d11 or 0))
            continue
        if (clean["quantity"] or 0) < 1 or price_ghs is None:
            add("quarantined: bad_quantity_or_price", True, -(d11 or 0))
            continue
        job_value = (clean["quantity"] * price_ghs).quantize(rules.CENT, rounding=ROUND_HALF_UP)
        if d11 is None:
            add("price unreadable to D11's plain cast, read by the job", False, job_value)
        elif d11 != job_value:
            add("valued differently by D11 and the job", False, job_value - d11)
        key = rules.k3_key(clean)
        if key in seen_keys:
            add("same purchase already stored (K3): copy not counted", True, -job_value)
            continue
        seen_keys.add(key)
        stored_count += 1
        stored_value += job_value
    return Bridge(d11_total, steps, stored_count, stored_value)


def print_bridge(rows, result: Bridge) -> bool:
    """Print the bridge; True if the steps add up to the stored rows and value."""
    d11_total, steps, stored_count, stored_value = result
    print(f"{'step':<{STEP_WIDTH}} {'rows':>6} {'GHS':>16}")
    print(f"{'D11: purchase-like rows with 12+ fields, value as D11 reads it':<{STEP_WIDTH}} "
          f"{len(rows):>6} {d11_total:>16,.2f}")
    running_rows, running_value = len(rows), d11_total
    for name, step in steps.items():
        running_rows += step.row_change
        running_value += step.value
        print(f"{'  ' + name:<{STEP_WIDTH}} {step.row_change:>+6} {step.value:>+16,.2f}")
    print(f"{'= purchases stored (events), quantity x price in GHS':<{STEP_WIDTH}} "
          f"{stored_count:>6} {stored_value:>16,.2f}")
    rows_add_up = running_rows == stored_count
    value_adds_up = running_value == stored_value
    print(f"# check: steps add up: rows {running_rows} = {stored_count}: {rows_add_up}; "
          f"value {running_value:,.2f} = {stored_value:,.2f}: {value_adds_up}")
    return rows_add_up and value_adds_up


def main() -> int:
    """Parse the arguments, read the folder, print the bridge."""
    parser = argparse.ArgumentParser(
        description="Bridge from D11's purchase-like rows to stored purchases")
    parser.add_argument("folder", help="feed folder of the run")
    parser.add_argument("min_seq", type=int, nargs="?", default=0,
                        help="first file sequence number")
    parser.add_argument("max_seq", type=int, nargs="?", default=LAST_SEQ,
                        help="last file sequence number")
    args = parser.parse_args()
    if args.min_seq > args.max_seq:
        parser.error(f"min_seq {args.min_seq} is above max_seq {args.max_seq}")
    if not os.path.isdir(args.folder):
        parser.error(f"folder {args.folder} not found")
    names = files_in_landing_order(args.folder, args.min_seq, args.max_seq)
    rows, short_purchase_like = purchase_like_rows(args.folder, names)
    print(f"# purchase_bridge.py {args.folder} files {args.min_seq}-{args.max_seq}: "
          f"{len(names)} files")
    print("# purchase-like lines with fewer than 12 fields (not in D11; quarantined as "
          f"short_line): {short_purchase_like}")
    adds_up = print_bridge(rows, bridge(rows))
    return 0 if adds_up else 1


if __name__ == "__main__":
    sys.exit(main())
