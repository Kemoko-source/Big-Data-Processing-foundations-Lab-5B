"""Reading the feed with Spark: text lines first, then fields by position with Spark's CSV
parser.

Used by the streaming job (file_columns, and field_count / is_blank_line / is_header_line
through transform.parse_lines), by reconcile.py (file_columns), and by the diagnosis tools:
diagnose.py and key_check.py call read_lines, key_check.py also full_rows (which parses with
parse_fields), and cross_run.py is_blank_line / is_header_line. So every reader decides what a
blank line and a header line are by the same rule.
"""
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.contract import (FIELD_SPLIT_REGEX, FILE_GLOB, FILE_NAME_PATTERN, HEADER,
                                LAST_SEQ, LINE_SCHEMA, PARSE_DDL)
from kloudkart.feed_contract import HEADER_ID_TEST, HEADER_TIME_TEST


def is_blank_line(value: Column) -> Column:
    """A line of nothing but spaces (or NULL)."""
    return F.trim(F.coalesce(value, F.lit(""))) == ""


def is_header_line(value: Column) -> Column:
    """Not blank, and event_id and event_time are two of its fields, in any position or case
    (feed_contract.HEADER_ID_TEST / HEADER_TIME_TEST). A re-cased or reordered header is a
    header too; whether it is a documented one is decided separately."""
    return ~is_blank_line(value) & value.rlike(HEADER_ID_TEST) & value.rlike(HEADER_TIME_TEST)


def field_count(value: Column) -> Column:
    """Fields in the line, counting commas outside double quotes."""
    return F.size(F.split(value, FIELD_SPLIT_REGEX))


def file_columns(df: DataFrame) -> DataFrame:
    """The line and its file's name and landing (modification) time, from the file source's
    _metadata column; used by the streaming job and the tests alike."""
    return df.select(F.col("value"),
                     F.col("_metadata.file_name").alias("file_name"),
                     F.col("_metadata.file_modification_time").alias("landed_at"))


def file_size(df: DataFrame) -> DataFrame:
    """file_columns plus the file's size in bytes."""
    return df.select(F.col("value"),
                     F.col("_metadata.file_name").alias("file_name"),
                     F.col("_metadata.file_size").alias("file_size"),
                     F.col("_metadata.file_modification_time").alias("landed_at"))


def read_lines(spark: SparkSession, folder: str, min_seq: int = 0,
               max_seq: int = LAST_SEQ, with_size: bool = False) -> DataFrame:
    """Every line of every events_*.csv in folder (not its subfolders), with the file's name,
    sequence number and landing time (and size, with_size=True). A file whose name breaks the
    pattern has no sequence number and is kept (D01b). Header and blank lines are flagged
    by the job's own rule, not removed."""
    seq = F.regexp_extract("file_name", FILE_NAME_PATTERN, 1)
    source = spark.read.schema(LINE_SCHEMA).text(f"{folder}/{FILE_GLOB}")
    lines = file_size(source) if with_size else file_columns(source)
    return (lines
            .withColumn("seq", F.when(seq != "", seq.cast("int")))
            .filter(F.col("seq").isNull() | F.col("seq").between(min_seq, max_seq))
            .withColumn("is_header", is_header_line(F.col("value")))
            .withColumn("is_blank", is_blank_line(F.col("value")))
            .withColumn("n_fields", field_count(F.col("value"))))


def parse_fields(lines: DataFrame) -> DataFrame:
    """Data lines only, split into the documented columns by position (extra_* beyond 12)."""
    return (lines.filter(~F.col("is_header") & ~F.col("is_blank"))
            .withColumn("fields", F.from_csv(F.col("value"), PARSE_DDL, {"mode": "PERMISSIVE"}))
            .select("value", "file_name", "seq", "landed_at", "n_fields", "fields.*"))


def full_rows(lines: DataFrame) -> DataFrame:
    """Data lines that have at least the 12 documented fields."""
    return parse_fields(lines).filter(F.col("n_fields") >= len(HEADER))
