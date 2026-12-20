"""One micro-batch of feed lines -> the rows the job stores, with built-in functions only.

prepare(lines) returns one row per line, with
  `line_kind`   what the line is: 'blank', 'header' or 'data'
  `kind`        what the job does with it:
      'blank'       an empty line: counted in batch_files, not stored (none seen so far, D01e)
      'header'      a documented header: counted in batch_files, not stored
      'event'       a usable event, normalised, with its business key K3
      'quarantine'  a line the job cannot use, with `reason`. If a file's header is not one of
                    the documented ones, every line of that file, the header included, is
                    quarantined as 'bad_header': its columns cannot be trusted by position.
Every timestamp and number leaves Spark as text, so nothing depends on the driver's time zone;
PostgreSQL casts it back in the same transaction.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kloudkart import normalise
from kloudkart.contract import DOCUMENTED_HEADERS, HEADER, PARSE_DDL
from kloudkart.feed import field_count, is_blank_line, is_header_line
from kloudkart.feed_contract import KEY_SEPARATOR, NULL_MARK


def business_key(*columns):
    """A key over the given columns (data_findings.md finding 2,
    decisions/ADR-002-duplicate-safety.md): sha256 of the values as text joined with
    KEY_SEPARATOR; NULL is written as NULL_MARK so that it still separates."""
    return F.sha2(F.concat_ws(KEY_SEPARATOR, *[F.coalesce(column.cast("string"), F.lit(NULL_MARK))
                                               for column in columns]), 256)


def ts_text(column):
    """A timestamp as text in UTC with its zone, for PostgreSQL to cast back."""
    return F.concat(F.date_format(column, "yyyy-MM-dd HH:mm:ss.SSSSSS"), F.lit("+00"))


def parse_lines(lines: DataFrame) -> DataFrame:
    """Classify each line (blank, header, file with an undocumented header) and parse it.
    Blank and header lines are decided by kloudkart.feed's rule, shared with the diagnosis."""
    per_file = Window.partitionBy("file_name")
    return (lines
            .withColumn("is_blank", is_blank_line(F.col("value")))
            .withColumn("is_header", is_header_line(F.col("value")))
            # a file is bad if any of its header lines is not documented
            .withColumn("file_bad_header", F.max(
                (F.col("is_header") & ~F.col("value").isin(*DOCUMENTED_HEADERS)).cast("int"))
                .over(per_file) == 1)
            .withColumn("n_fields", field_count(F.col("value")))
            .withColumn("f", F.from_csv(F.col("value"), PARSE_DDL, {"mode": "PERMISSIVE"}))
            .select("value", "file_name", "landed_at", "is_blank", "is_header",
                    "file_bad_header", "n_fields",
                    "f.*"))


def normalise_fields(df: DataFrame) -> DataFrame:
    """Adds n_<field>: every raw field normalised (kloudkart.normalise), as the key uses them.
    Also used by diagnosis/key_check.py, so the key it measures is the one the job stores."""
    return (df.withColumn("n_event_id", normalise.text(F.col("event_id")))
            .withColumn("n_session", normalise.text(F.col("session_id")))
            .withColumn("n_customer", normalise.text(F.col("customer_id")))
            .withColumn("n_product", normalise.text(F.col("product_id")))
            .withColumn("n_time", normalise.event_time_utc(F.col("event_time")))
            .withColumn("n_type", normalise.event_type(F.col("event_type")))
            .withColumn("n_category", normalise.category(F.col("category")))
            .withColumn("n_quantity", F.trim(F.col("quantity")).try_cast("int"))
            .withColumn("n_price", normalise.price(F.col("unit_price")))
            .withColumn("n_currency", normalise.text(F.col("currency")))
            .withColumn("n_device", normalise.text(F.col("device")))
            .withColumn("n_city", normalise.text(F.col("city"))))


def price_in_ghs():
    """GHp is pesewas (finding 1); any other currency has no cedi price."""
    return (F.when(F.col("n_currency") == "GHS", F.col("n_price"))
            .when(F.col("n_currency") == "GHp", F.col("n_price") / 100))


def quarantine_reason(price_ghs):
    """Quarantine reasons, checked in this order: the first that applies is recorded."""
    return (F.when(F.col("file_bad_header"), "bad_header")
            .when(F.col("n_fields") < len(HEADER), "short_line")
            .when(F.col("n_time").isNull(), "bad_event_time")
            .when(F.col("n_type").isNull(), "unknown_event_type")
            # finding 8: a purchase needs a quantity of at least 1 and a price in cedis;
            # views and cart adds keep their row whatever their quantity says
            .when((F.col("n_type") == "purchase")
                  & ((F.coalesce(F.col("n_quantity"), F.lit(0)) < 1) | price_ghs.isNull()),
                  "bad_quantity_or_price"))


def k3_key():
    """K3, the business key the job stores (decisions/ADR-002-duplicate-safety.md): every
    normalised field except event_id. Needs normalise_fields' n_* columns."""
    return business_key(F.col("n_session"), F.col("n_customer"), F.col("n_product"),
                        F.col("n_time"), F.col("n_type"), F.col("n_category"),
                        F.col("n_quantity"), F.col("n_price"), F.col("n_currency"),
                        F.col("n_device"), F.col("n_city"))


def prepare(lines: DataFrame) -> DataFrame:
    """lines: value, file_name, landed_at (the file source's metadata), one row per line.
    Returns the columns of kloudkart.columns.STAGE_COLUMNS, in that order."""
    normalised = normalise_fields(parse_lines(lines))
    price_ghs = price_in_ghs()
    reason = quarantine_reason(price_ghs)
    return (normalised.withColumn("line_kind", F.when(F.col("is_blank"), "blank")
                                  .when(F.col("is_header"), "header").otherwise("data"))
            .withColumn("kind", F.when(F.col("is_blank"), "blank")
                        .when(F.col("file_bad_header"), "quarantine")   # header line included
                        .when(F.col("is_header"), "header")
                        .when(reason.isNotNull(), "quarantine").otherwise("event"))
            .withColumn("reason", F.when(F.col("kind") == "quarantine", reason))
            .select(
                "line_kind", "kind", "reason",
                F.when(F.col("kind") == "event", k3_key()).alias("event_key"),
                F.col("n_event_id").alias("event_id"),
                F.col("n_session").alias("session_id"),
                F.col("n_customer").alias("customer_id"),
                F.col("n_product").alias("product_id"),
                ts_text(F.col("n_time")).alias("event_time"),
                F.col("n_type").alias("event_type"),
                F.col("n_category").alias("category"),
                F.col("n_quantity").cast("string").alias("quantity"),
                F.col("n_price").cast("string").alias("unit_price"),
                F.col("n_currency").alias("currency"),
                price_ghs.cast("decimal(12,2)").cast("string").alias("price_ghs"),
                F.col("n_device").alias("device"),
                F.col("n_city").alias("city"),
                "file_name",
                ts_text(F.col("landed_at")).alias("landed_at"),
                F.col("value").alias("line"),
                F.sha2(F.col("value"), 256).alias("line_sha256")))
