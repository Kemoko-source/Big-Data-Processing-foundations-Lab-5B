"""Reading the feed: text lines first, then fields by position with Spark's CSV parser.

Shared by the checks and (later) the streaming job, so both read the files the same way.
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from kloudkart.contract import (FIELD_SPLIT_REGEX, FILE_GLOB, FILE_NAME_PATTERN, HEADER,
                                LINE_SCHEMA, PARSE_DDL)


def file_columns(df: DataFrame) -> DataFrame:
    """The line and its file's name and landing (modification) time, from the file source's
    _metadata column; used by the streaming job and the tests alike."""
    return df.select(F.col("value"),
                     F.col("_metadata.file_name").alias("file_name"),
                     F.col("_metadata.file_modification_time").alias("landed_at"))


def read_lines(spark: SparkSession, folder: str, min_seq: int = 0,
               max_seq: int = 999999) -> DataFrame:
    """Every line of every events_*.csv in folder (not its subfolders), with the file's name,
    sequence number and landing time. Header and blank lines are flagged, not removed."""
    seq = F.regexp_extract("file_name", FILE_NAME_PATTERN, 1)
    return (spark.read.schema(LINE_SCHEMA).text(f"{folder}/{FILE_GLOB}")
            .select(F.col("value"),
                    F.col("_metadata.file_name").alias("file_name"),
                    F.col("_metadata.file_modification_time").alias("landed_at"))
            .withColumn("seq", F.when(seq != "", seq.cast("int")))
            .filter(F.col("seq").isNull() | F.col("seq").between(min_seq, max_seq))
            .withColumn("is_header", F.col("value").startswith("event_id,"))
            .withColumn("is_blank", F.trim(F.col("value")) == "")
            .withColumn("n_fields", F.size(F.split(F.col("value"), FIELD_SPLIT_REGEX))))


def parse_fields(lines: DataFrame) -> DataFrame:
    """Data lines only, split into the documented columns by position (extra_* beyond 12)."""
    return (lines.filter(~F.col("is_header") & ~F.col("is_blank"))
            .withColumn("f", F.from_csv(F.col("value"), PARSE_DDL, {"mode": "PERMISSIVE"}))
            .select("value", "file_name", "seq", "landed_at", "n_fields", "f.*"))


def full_rows(lines: DataFrame) -> DataFrame:
    """Data lines that have at least the 12 documented fields."""
    return parse_fields(lines).filter(F.col("n_fields") >= len(HEADER))
