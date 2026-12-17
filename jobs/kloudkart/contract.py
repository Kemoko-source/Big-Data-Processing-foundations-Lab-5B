"""The feed's contract: what event_generator.py documents in its header.

Every file is read as text lines with LINE_SCHEMA (one string column), then split into
fields with Spark's own CSV parser (from_csv), so that a line with too few or too many
fields is seen and counted rather than silently padded or cut by the CSV reader.
"""
from pyspark.sql.types import StringType, StructField, StructType

# Column order documented in the generator's header ("WHAT IT WRITES").
HEADER = ["event_id", "event_time", "session_id", "customer_id", "product_id",
          "category", "event_type", "quantity", "unit_price", "currency",
          "device", "city"]

# File names: events_<seq:06d>_<wallclock:%Y%m%dT%H%M%S>.csv (generator header).
FILE_NAME_PATTERN = r"^events_(\d{6})_(\d{8}T\d{6})\.csv$"
FILE_GLOB = "events_*.csv"

# The text source accepts exactly one string column.
LINE_SCHEMA = StructType([StructField("value", StringType(), nullable=True)])

# Split a CSV line on commas that are outside double quotes, to count its fields.
FIELD_SPLIT_REGEX = r',(?=(?:[^"]*"[^"]*")*[^"]*$)'

# Parse up to this many fields per line; anything beyond HEADER lands in extra_* columns.
MAX_FIELDS = 16
PARSE_DDL = ", ".join(
    [f"{c} STRING" for c in HEADER]
    + [f"extra_{i} STRING" for i in range(1, MAX_FIELDS - len(HEADER) + 1)])
