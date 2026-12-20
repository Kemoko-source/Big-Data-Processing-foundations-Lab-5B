"""The feed's contract as plain values, with no imports: what event_generator.py documents in
its header, and the few fixed values the rules share. Imported by the Spark job (through
contract.py and normalise.py) and by the plain-Python tools (the poller, status.py and the
diagnosis tools), so every reader uses one copy.

Regular expressions are kept as text in Java/Python-compatible syntax. Python code must compile
them with re.ASCII, so that \\d and \\s mean what they mean in Spark (ASCII only).
"""

# Column order documented in the generator's header ("WHAT IT WRITES").
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]

# The two headers the feed has used (D01c, D02b). Compared exactly: a different order, case,
# spacing or extra column is not documented, so the file is quarantined (finding 6).
DOCUMENTED_HEADERS = [",".join(HEADER), ",".join(HEADER + ["ab_variant"])]

# A line is a header if two of its fields are the column names event_id and event_time, in any
# position and any case, quoted or not. A data line never holds those words as whole fields,
# so a reordered or re-cased header is still recognised as a header (and then quarantined).
_HEADER_FIELD = r'(^|,)\s*"?{}"?\s*(,|$)'
HEADER_ID_TEST = "(?i)" + _HEADER_FIELD.format("event_id")
HEADER_TIME_TEST = "(?i)" + _HEADER_FIELD.format("event_time")

# File names: events_<seq:06d>_<wallclock:%Y%m%dT%H%M%S>.csv (generator header).
FILE_PREFIX = "events_"
FILE_SUFFIX = ".csv"
FILE_GLOB = f"{FILE_PREFIX}*{FILE_SUFFIX}"
FILE_NAME_PATTERN = r"^events_(\d{6})_(\d{8}T\d{6})\.csv$"
# The largest 6-digit sequence number: a range ending here means "to the last file".
LAST_SEQ = 999_999

# Split a CSV line on commas that are outside double quotes, to count its fields.
FIELD_SPLIT_REGEX = r',(?=(?:[^"]*"[^"]*")*[^"]*$)'
# Parse up to this many fields per line; anything beyond HEADER lands in extra_* columns.
MAX_FIELDS = 16

# The business key: normalised fields joined with this separator, NULL written as NULL_MARK
# so that it still separates (decisions/ADR-002-duplicate-safety.md).
KEY_SEPARATOR = "\u0001"
NULL_MARK = "<null>"

# Event-type spellings (finding 3): letters only, lower case -> canonical type.
# 'checkout' counts as a purchase: the team's decision on D11b's evidence, pending Finance
# (data_findings.md finding 3, "What the pipeline does", and "Could not verify"). If Finance
# says no, delete that entry and recount: every raw line, spelling included, is kept in
# event_sources, so the mapping can be reversed.
EVENT_TYPES = {
    "view": "view", "pageview": "view", "productview": "view",
    "addtocart": "cart_add", "cartadd": "cart_add",
    "purchase": "purchase", "checkout": "purchase",
}

# The scoreboard's category for an event with no category (the scoreboard key is NOT NULL).
BLANK_CATEGORY = "(blank)"
