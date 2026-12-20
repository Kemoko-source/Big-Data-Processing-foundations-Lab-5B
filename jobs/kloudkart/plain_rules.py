"""The job's rules in plain Python (no Spark): normalise.py and transform.prepare, ported line
by line, for the tools that read the feed without Spark (the poller, jobs/poller.py, and
jobs/diagnosis/purchase_bridge.py). jobs/tests/compare_engines.py checks that the poller,
built on these functions, stores exactly the rows the Spark job stores.

Spark behaviour matched on purpose: trim removes spaces only; \\d and \\s are ASCII (every
pattern is compiled with re.ASCII); lines split on \\n, \\r\\n or \\r; bad UTF-8 bytes are
replaced; casts that fail give None (try_cast); decimals round half up.
"""
import csv
import datetime as dt
import hashlib
import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from kloudkart.columns import STAGE_COLUMNS
from kloudkart.feed_contract import (DOCUMENTED_HEADERS, EVENT_TYPES, FIELD_SPLIT_REGEX,
                                     HEADER, HEADER_ID_TEST, HEADER_TIME_TEST, KEY_SEPARATOR,
                                     NULL_MARK)

UTC = dt.timezone.utc
CENT = Decimal("0.01")
DECIMAL_12_2_LIMIT = Decimal("1e10")      # decimal(12,2) holds less than 10^10: above -> NULL
INT_MIN, INT_LIMIT = -2**31, 2**31        # Spark INT: -2^31 <= value < 2^31

FIELD_SPLIT = re.compile(FIELD_SPLIT_REGEX, re.ASCII)
HEADER_ID = re.compile(HEADER_ID_TEST, re.ASCII)
HEADER_TIME = re.compile(HEADER_TIME_TEST, re.ASCII)
JAVA_SPACE = re.compile(r"[ \t\n\x0b\f\r]+")     # Java regex \s, as Spark's regexp_replace
NOT_A_LETTER = re.compile(r"[^A-Za-z]")
GHS_PREFIX = re.compile(r"^GHS\s*", re.ASCII | re.IGNORECASE)
EPOCH_MS = re.compile(r"^\d{13}$", re.ASCII)
DAY_FIRST = re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$", re.ASCII)
ISO = re.compile(r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?"
                 r"(Z|[+-]\d{2}:?\d{2})?$", re.ASCII)
INT = re.compile(r"^[+-]?\d+$", re.ASCII)
DECIMAL_TEXT = re.compile(r"^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$", re.ASCII)
LINE_BREAK = re.compile(r"\r\n|\r|\n")


# ---- normalise.py ----------------------------------------------------------------------------
def strim(value):
    """Spark trim(): spaces only."""
    return None if value is None else value.strip(" ")


def text(value):
    """Trimmed text, None when blank."""
    trimmed = strim(value)
    return trimmed if trimmed else None


def event_type(value):
    """Canonical type, or None for a spelling not in EVENT_TYPES."""
    if value is None:
        return None
    return EVENT_TYPES.get(NOT_A_LETTER.sub("", value).lower())


def event_time_utc(value):
    """The four readable formats (finding 5), all UTC; anything else is None."""
    trimmed = strim(value)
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
            year, month, day, hour, minute, second, fraction, zone = iso_match.groups()
            micro = int((fraction or "0")[:6].ljust(6, "0"))
            stamp = dt.datetime(int(year), int(month), int(day), int(hour), int(minute),
                                int(second), micro, UTC)
            if zone and zone != "Z":
                sign = 1 if zone[0] == "+" else -1
                offset = zone[1:].replace(":", "")
                stamp -= sign * dt.timedelta(hours=int(offset[:2]), minutes=int(offset[2:]))
            return stamp
    except ValueError:             # impossible date or time: None, as try_cast / try_to_timestamp
        return None
    return None


def category(value):
    """Spelling only (finding 7): trim, lower case, '&' -> 'and', single spaces."""
    if value is None:
        return None
    return JAVA_SPACE.sub(" ", strim(value).lower().replace("&", "and"))


def decimal_12_2(digits):
    """try_cast(digits AS DECIMAL(12,2)): rounded half up, None if unreadable or too large.
    Only a plain ASCII number is read: Python's Decimal would also take '1_000', non-ASCII
    digits, 'NaN' and 'Infinity', which Spark's cast does not."""
    digits = digits.strip()
    if not DECIMAL_TEXT.match(digits):
        return None
    try:
        amount = Decimal(digits)
    except InvalidOperation:
        return None
    amount = amount.quantize(CENT, rounding=ROUND_HALF_UP)
    return amount if abs(amount) < DECIMAL_12_2_LIMIT else None


def price(value):
    """Finding 8: strip a 'GHS ' prefix and thousands separators; 'null', 'N/A' and blank are
    no price (None). The currency is not applied here (GHp is pesewas, finding 1)."""
    trimmed = strim(value)
    if trimmed is None:
        return None
    digits = GHS_PREFIX.sub("", trimmed).replace(",", "")
    if digits.lower() in ("", "null", "n/a"):
        return None
    return decimal_12_2(digits)


def quantity(value):
    """trim then try_cast(... AS INT): ASCII digits with an optional sign, in INT range."""
    trimmed = strim(value)
    if trimmed is None or not INT.match(trimmed):
        return None
    number = int(trimmed)
    return number if INT_MIN <= number < INT_LIMIT else None


def in_ghs(amount, currency):
    """GHS as is, GHp (pesewas) / 100 rounded half up; any other currency has no cedi price."""
    if amount is None:
        return None
    if currency == "GHS":
        return amount
    if currency == "GHp":
        return (amount / 100).quantize(CENT, rounding=ROUND_HALF_UP)
    return None


# ---- the business key ------------------------------------------------------------------------
def ts_text(stamp):
    """date_format(..., 'yyyy-MM-dd HH:mm:ss.SSSSSS') + '+00', as transform.ts_text."""
    return None if stamp is None else stamp.strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"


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


def business_key(*values):
    """transform.business_key: sha256 of the values joined with KEY_SEPARATOR."""
    joined = KEY_SEPARATOR.join(spark_string(value) for value in values)
    return hashlib.sha256(joined.encode()).hexdigest()


# ---- reading lines ---------------------------------------------------------------------------
def read_lines(path):
    """Lines as Spark's text source gives them: split on \\n, \\r\\n or \\r, no empty last
    line after a final line break, bytes decoded as UTF-8 (bad bytes replaced)."""
    with open(path, "rb") as source:
        data = source.read().decode("utf-8", errors="replace")
    lines = LINE_BREAK.split(data)
    if lines and lines[-1] == "":
        lines.pop()
    return lines


def is_blank(line):
    """transform's blank line: nothing but spaces."""
    return strim(line) == ""


def is_header(line):
    """transform's header line: not blank, with event_id and event_time as whole fields."""
    return (not is_blank(line)) and bool(HEADER_ID.search(line)) and bool(HEADER_TIME.search(line))


def field_count(line):
    """Fields in the line, counting commas outside double quotes."""
    return len(FIELD_SPLIT.split(line))


def parse_fields(line):
    """The documented fields by position; an empty field is None (Spark CSV)."""
    try:
        row = next(csv.reader([line]))
    except (csv.Error, StopIteration):
        row = []
    row = [None if field == "" else field for field in row]
    return (row + [None] * len(HEADER))[:len(HEADER)]


def has_bad_header(lines):
    """A file is bad if any of its header lines is not one of the documented headers."""
    return any(is_header(line) and line not in DOCUMENTED_HEADERS for line in lines)


# ---- transform.prepare -----------------------------------------------------------------------
def as_text(value):
    """A value as the stage table's text, NULL kept as None."""
    return None if value is None else str(value)


def clean_fields(fields):
    """normalise_fields: every raw field (a dict by HEADER name) normalised."""
    return {"event_id": text(fields["event_id"]), "session": text(fields["session_id"]),
            "customer": text(fields["customer_id"]), "product": text(fields["product_id"]),
            "time": event_time_utc(fields["event_time"]),
            "type": event_type(fields["event_type"]),
            "category": category(fields["category"]), "quantity": quantity(fields["quantity"]),
            "price": price(fields["unit_price"]), "currency": text(fields["currency"]),
            "device": text(fields["device"]), "city": text(fields["city"])}


def k3_key(clean):
    """transform.k3_key over clean_fields' result."""
    return business_key(clean["session"], clean["customer"], clean["product"], clean["time"],
                        clean["type"], clean["category"], clean["quantity"], clean["price"],
                        clean["currency"], clean["device"], clean["city"])


def quarantine_reason(bad_header, fields_in_line, clean, price_ghs):
    """transform.quarantine_reason: the first reason that applies, or None."""
    if bad_header:
        return "bad_header"
    if fields_in_line < len(HEADER):
        return "short_line"
    if clean["time"] is None:
        return "bad_event_time"
    if clean["type"] is None:
        return "unknown_event_type"
    if clean["type"] == "purchase" and ((clean["quantity"] or 0) < 1 or price_ghs is None):
        return "bad_quantity_or_price"
    return None


def prepare_file(path, name, landed_at):
    """One stage row per line of the file, as a tuple in STAGE_COLUMNS order."""
    lines = read_lines(path)
    bad_header = has_bad_header(lines)
    landed_text = ts_text(landed_at)
    for line in lines:
        blank = is_blank(line)
        header = is_header(line)
        line_kind = "blank" if blank else "header" if header else "data"
        clean = clean_fields(dict(zip(HEADER, parse_fields(line))))
        price_ghs = in_ghs(clean["price"], clean["currency"])
        reason = quarantine_reason(bad_header, field_count(line), clean, price_ghs)
        if blank:
            kind = "blank"
        elif bad_header:
            kind = "quarantine"                  # the header line included
        elif header:
            kind = "header"
        else:
            kind = "quarantine" if reason else "event"
        stage_row = {
            "line_kind": line_kind, "kind": kind,
            "reason": reason if kind == "quarantine" else None,
            "event_key": k3_key(clean) if kind == "event" else None,
            "event_id": clean["event_id"], "session_id": clean["session"],
            "customer_id": clean["customer"], "product_id": clean["product"],
            "event_time": ts_text(clean["time"]), "event_type": clean["type"],
            "category": clean["category"], "quantity": as_text(clean["quantity"]),
            "unit_price": as_text(clean["price"]), "currency": clean["currency"],
            "price_ghs": as_text(price_ghs), "device": clean["device"], "city": clean["city"],
            "file_name": name, "landed_at": landed_text, "line": line,
            "line_sha256": hashlib.sha256(line.encode()).hexdigest()}
        yield tuple(stage_row[column] for column in STAGE_COLUMNS)   # KeyError if they drift
