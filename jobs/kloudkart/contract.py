"""The feed's contract for the Spark job: the plain values from feed_contract.py, plus the
Spark schema the files are read with.

Every file is read as text lines with LINE_SCHEMA (one string column), then split into
fields with Spark's own CSV parser (from_csv), so that a line with too few or too many
fields is seen and counted rather than silently padded or cut by the CSV reader.
"""
from pyspark.sql.types import StringType, StructField, StructType

from kloudkart.feed_contract import (DOCUMENTED_HEADERS, FIELD_SPLIT_REGEX, FILE_GLOB,
                                     FILE_NAME_PATTERN, HEADER, LAST_SEQ, MAX_FIELDS)

# The plain values are re-exported, so the Spark modules import the whole contract from here.
__all__ = ["DOCUMENTED_HEADERS", "FIELD_SPLIT_REGEX", "FILE_GLOB", "FILE_NAME_PATTERN", "HEADER",
           "LAST_SEQ", "LINE_SCHEMA", "MAX_FIELDS", "PARSE_DDL"]

# The text source accepts exactly one string column.
LINE_SCHEMA = StructType([StructField("value", StringType(), nullable=True)])

# from_csv's schema: the documented columns by position, then extra_1 ... up to MAX_FIELDS.
PARSE_DDL = ", ".join(
    [f"{column} STRING" for column in HEADER]
    + [f"extra_{i} STRING" for i in range(1, MAX_FIELDS - len(HEADER) + 1)])
