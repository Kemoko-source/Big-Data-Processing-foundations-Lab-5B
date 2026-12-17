"""diagnose.py [folder] [--min-seq N] [--max-seq N]: read-only checks on the shopper-event
feed, for data_findings.md.

    ./scripts/diagnose.sh <label> [folder] [--min-seq N] [--max-seq N]

The sequence range picks one generator run out of a folder that holds several (each run
restarts the same event sequence with new times; see D04g).

Every file named events_*.csv is read as text lines (LINE_SCHEMA), so nothing is padded,
cut or dropped by a CSV reader before it is counted. Nothing is written anywhere: the
output is this script's stdout. Run it while the generator is stopped, so no file is read
half-written (about 2% of files are copied into place, not renamed).

Checks D01-D12 print counts, not judgements; the findings and their ranking are written
up in data_findings.md.
"""
import argparse
import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from kloudkart.contract import (FIELD_SPLIT_REGEX, FILE_GLOB, FILE_NAME_PATTERN, HEADER,
                                LINE_SCHEMA, PARSE_DDL)
from kloudkart.session import spark_session

SHOW_ROWS = 60


def show(code: str, title: str, df, n: int = SHOW_ROWS) -> None:
    print(f"\n## {code} {title}", flush=True)
    df.show(n, truncate=False)
    sys.stdout.flush()


def say(line: str) -> None:
    print(line, flush=True)


def shape(col):
    """A value's shape: digits -> 9, letters -> a, so formats can be counted."""
    return F.regexp_replace(F.regexp_replace(col, "[0-9]", "9"), "[A-Za-z]", "a")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("folder", nargs="?", default=os.environ.get("LANDING_DIR"))
    ap.add_argument("--min-seq", type=int, default=0)
    ap.add_argument("--max-seq", type=int, default=999999)
    args = ap.parse_args()
    folder = args.folder
    spark = spark_session("kloudkart-diagnosis")
    say(f"# diagnose.py on {folder}/{FILE_GLOB}, sequence {args.min_seq}-{args.max_seq}")

    file_seq = F.regexp_extract("file_name", FILE_NAME_PATTERN, 1)
    lines = (spark.read.schema(LINE_SCHEMA).text(f"{folder}/{FILE_GLOB}")
             .select(F.col("value"),
                     F.col("_metadata.file_name").alias("file_name"),
                     F.col("_metadata.file_size").alias("file_size"),
                     F.col("_metadata.file_modification_time").alias("landed_at"))
             # a name that breaks the pattern has no sequence number: keep it (D01b)
             .filter((file_seq == "") | file_seq.cast("int").between(args.min_seq, args.max_seq))
             .withColumn("is_header", F.col("value").startswith("event_id,"))
             .withColumn("is_blank", F.trim(F.col("value")) == "")
             .withColumn("n_fields",
                         F.size(F.split(F.col("value"), FIELD_SPLIT_REGEX)))
             .cache())

    # ------------------------------------------------------------------ D01 files
    files = (lines.groupBy("file_name", "file_size", "landed_at")
             .agg(F.count_if("is_header").alias("header_lines"),
                  F.count_if("is_blank").alias("blank_lines"),
                  F.count_if(~F.col("is_header") & ~F.col("is_blank")).alias("data_lines"),
                  F.max(F.when(F.col("is_header"), F.col("value"))).alias("header"),
                  F.sha2(F.concat_ws("\n", F.array_sort(F.collect_list(
                      F.when(~F.col("is_header") & ~F.col("is_blank"), F.col("value"))))),
                      256).alias("content_sha256"))
             .withColumn("seq", F.regexp_extract("file_name", FILE_NAME_PATTERN, 1).cast("int"))
             .withColumn("name_time", F.try_to_timestamp(
                 F.regexp_extract("file_name", FILE_NAME_PATTERN, 2), F.lit("yyyyMMdd'T'HHmmss")))
             .cache())

    totals = lines.agg(F.count("*").alias("lines"),
                       F.count_if("is_header").alias("header_lines"),
                       F.count_if("is_blank").alias("blank_lines"),
                       F.count_if(~F.col("is_header") & ~F.col("is_blank")).alias("data_lines"),
                       F.countDistinct("file_name").alias("files"),
                       F.min("landed_at").alias("first_landed"),
                       F.max("landed_at").alias("last_landed"))
    show("D01a", "Totals: lines = header + blank + data", totals)

    show("D01b", "File names that do not match events_<6 digits>_<yyyymmddThhmmss>.csv",
         files.filter(F.col("seq").isNull()).select("file_name"))
    show("D01c", "Header lines per file (expected 1) and distinct headers",
         files.groupBy("header_lines", "header").count().orderBy("header_lines"))
    show("D01d", "Files with no header line", files.filter("header_lines = 0")
         .select("file_name", "data_lines", "landed_at").orderBy("seq"))
    show("D01e", "Files with blank lines or no data lines",
         files.filter("blank_lines > 0 OR data_lines = 0")
         .select("file_name", "blank_lines", "data_lines").orderBy("seq"))
    show("D01f", "Rows per file (data lines)",
         files.agg(F.min("data_lines").alias("min"),
                   F.percentile_approx("data_lines", 0.5).alias("median"),
                   F.max("data_lines").alias("max"),
                   F.sum("data_lines").alias("total")))

    seqs = sorted(r.seq for r in files.select("seq").collect() if r.seq is not None)
    missing = sorted(set(range(seqs[0], seqs[-1] + 1)) - set(seqs)) if seqs else []
    repeated = sorted({s for s in seqs if seqs.count(s) > 1})
    say(f"\n## D01g Sequence numbers\nrange {seqs[0] if seqs else None}-"
        f"{seqs[-1] if seqs else None}, files {len(seqs)}, "
        f"missing {len(missing)}: {missing[:50]}, repeated {len(repeated)}: {repeated[:50]}")

    by_seq = Window.orderBy("seq")
    order = (files.filter(F.col("seq").isNotNull())
             .withColumn("prev_landed", F.lag("landed_at").over(by_seq))
             .withColumn("landed_minus_name_s",
                         (F.unix_micros("landed_at") - F.unix_micros("name_time")) / 1e6))
    show("D01h", "Files that landed before the file with the previous sequence number",
         order.filter("landed_at < prev_landed")
         .select("file_name", "landed_at", "prev_landed").orderBy("seq"))
    show("D01i", "Landing time minus the time in the file name, seconds "
         "(the name's clock vs the file system's)",
         order.agg(F.min("landed_minus_name_s").alias("min"),
                   F.percentile_approx("landed_minus_name_s", 0.5).alias("median"),
                   F.max("landed_minus_name_s").alias("max")))
    show("D01j", "Files with identical data lines under different names",
         files.groupBy("content_sha256")
         .agg(F.count("*").alias("files"), F.sort_array(F.collect_list("file_name")).alias("names"))
         .filter("files > 1").drop("content_sha256"))

    # ------------------------------------------------------------- D02 line shape
    data = (lines.filter(~F.col("is_header") & ~F.col("is_blank"))
            .join(files.select("file_name", "header"), "file_name")
            .withColumn("has_extra_header_col",
                        F.size(F.split("header", ",")) > len(HEADER))
            .withColumn("f", F.from_csv(F.col("value"), PARSE_DDL, {"mode": "PERMISSIVE"}))
            .select("file_name", "landed_at", "value", "n_fields", "has_extra_header_col", "f.*")
            .cache())

    show("D02a", "Fields per data line, by whether the file's header has extra columns "
         "(NULL = file has no header)",
         data.groupBy("n_fields", "has_extra_header_col").count()
         .orderBy("n_fields", "has_extra_header_col"))
    show("D02b", "Extra header columns seen", files.filter(
        F.size(F.split("header", ",")) > len(HEADER))
         .groupBy("header").count())
    show("D02c", "Values in the first extra field (lines with more than 12 fields)",
         data.filter(F.col("n_fields") > len(HEADER)).groupBy("extra_1").count())
    show("D02d", "Lines with fewer than 12 fields: examples (first 60 characters)",
         data.filter(F.col("n_fields") < len(HEADER))
         .select("file_name", "n_fields", F.substring("value", 1, 60).alias("line_start")), 20)
    show("D02e", "Lines containing a double quote", data.agg(
        F.count_if(F.col("value").contains('"')).alias("lines_with_quotes")))

    full = data.filter(F.col("n_fields") >= len(HEADER))

    # --------------------------------------------------------------- D03 event_type
    show("D03", "event_type values as written (lines with at least 12 fields)",
         full.groupBy("event_type").count().orderBy(F.desc("count")))

    # ---------------------------------------------------------------- D04 event_id
    show("D04a", "event_id: blank, and shapes (digits as 9, letters as a)",
         full.groupBy(F.when(F.trim("event_id") == "", "<blank>")
                      .when(F.col("event_id").isNull(), "<null>")
                      .otherwise(shape(F.col("event_id"))).alias("event_id_shape"))
         .count().orderBy(F.desc("count")))
    row_cols = [c for c in HEADER if c != "event_id"]
    ids = (full.filter(F.col("event_id").isNotNull())
           .groupBy("event_id")
           .agg(F.count("*").alias("rows"),
                F.countDistinct("file_name").alias("files"),
                F.countDistinct(F.concat_ws("\u0001", *[F.coalesce(F.col(c), F.lit("<null>"))
                                                        for c in row_cols])).alias("versions"))
           .filter("rows > 1"))
    show("D04b", "Repeated event_id: same content (versions = 1) or different, "
         "same file or across files",
         ids.groupBy((F.col("versions") > 1).alias("content_differs"),
                     (F.col("files") > 1).alias("across_files"), "rows")
         .agg(F.count("*").alias("event_ids")).orderBy("content_differs", "across_files"))
    diff_ids = ids.filter("versions > 1").select("event_id")
    per_field = (full.join(diff_ids, "event_id").groupBy("event_id")
                 .agg(*[(F.countDistinct(F.coalesce(F.col(c), F.lit("<null>"))) > 1)
                        .cast("int").alias(c) for c in row_cols]))
    show("D04c", "For repeated event_ids whose content differs: how many differ in each field",
         per_field.agg(*[F.sum(c).alias(c) for c in row_cols]))
    show("D04d", "Same content under different event_ids (all fields but event_id equal)",
         full.groupBy(*row_cols).agg(F.countDistinct("event_id").alias("ids"))
         .filter("ids > 1").groupBy("ids").count())
    show("D04e", "Examples: one event_id, different content (first 3 ids)",
         full.join(diff_ids.orderBy("event_id").limit(3), "event_id")
         .select("event_id", "file_name", "event_time", "session_id", "product_id",
                 "event_type", "unit_price").orderBy("event_id", "file_name"), 12)
    same_content = (full.groupBy(*row_cols)
                    .agg(F.countDistinct("event_id").alias("ids"),
                         F.countDistinct("file_name").alias("files"))
                    .filter("ids > 1"))
    show("D04f", "Same content under different event_ids: same file or across files, by type",
         same_content.groupBy((F.col("files") > 1).alias("across_files"), "event_type")
         .count().orderBy("across_files", "event_type"))

    no_time_cols = [c for c in row_cols if c != "event_time"]
    across = (full.withColumn("seq", F.regexp_extract("file_name", FILE_NAME_PATTERN, 1)
                              .cast("int"))
              .groupBy("event_id")
              .agg(F.countDistinct("file_name").alias("files"),
                   (F.max("seq") - F.min("seq")).alias("seq_gap"),
                   F.countDistinct(F.concat_ws("\u0001", *[F.coalesce(F.col(c), F.lit("<null>"))
                                                           for c in no_time_cols]))
                   .alias("versions_ignoring_time"))
              .filter("files > 1"))
    show("D04g", "event_ids in more than one file: distance in sequence numbers, and whether "
         "only event_time differs (a constant gap = a whole run repeated)",
         across.groupBy("seq_gap", (F.col("versions_ignoring_time") == 1)
                        .alias("same_apart_from_time"))
         .count().orderBy(F.desc("count")), 20)

    # -------------------------------------------------------------- D05 event_time
    t = F.col("event_time")
    time_shape = (F.when(t.isNull() | (F.trim(t) == ""), "blank")
                  .when(t.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$"), "iso_T_Z")
                  .when(t.rlike(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(\.\d+)?[+-]\d{2}:?\d{2}$"),
                        "iso_offset")
                  .when(t.rlike(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?$"), "iso_T_no_zone")
                  .when(t.rlike(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$"), "iso_space_no_zone")
                  .when(t.rlike(r"^\d{10}(\.\d+)?$"), "epoch_seconds")
                  .when(t.rlike(r"^\d{13}$"), "epoch_millis")
                  .otherwise("other"))
    timed = full.withColumn("time_shape", time_shape)
    show("D05a", "event_time shapes, with an example of each",
         timed.groupBy("time_shape").agg(F.count("*").alias("rows"),
                                         F.min("event_time").alias("example"))
         .orderBy(F.desc("rows")))
    show("D05b", "event_time shape 'other': examples",
         timed.filter("time_shape = 'other'").groupBy(shape(t).alias("shape"))
         .agg(F.count("*").alias("rows"), F.min("event_time").alias("example")), 20)

    slash = timed.filter(t.rlike(r"^\d{2}/\d{2}/\d{4}"))
    show("D05b2", "dd/MM or MM/dd? rows whose first or second number is above 12",
         slash.agg(F.count("*").alias("rows"),
                   F.count_if(F.substring(t, 1, 2).cast("int") > 12).alias("first_above_12"),
                   F.count_if(F.substring(t, 4, 2).cast("int") > 12).alias("second_above_12")))
    show("D05b3", "Zone offsets written in event_time",
         timed.filter("time_shape = 'iso_offset'")
         .groupBy(F.regexp_extract(t, r"([+-]\d{2}:?\d{2})$", 1).alias("offset")).count())
    show("D05c", "Shapes that Spark's plain cast to TIMESTAMP cannot read",
         timed.withColumn("plain", F.expr("try_cast(event_time AS TIMESTAMP)"))
         .groupBy("time_shape")
         .agg(F.count_if(F.col("plain").isNull()).alias("unparsed"), F.count("*").alias("rows")))

    # A candidate reading of every shape, to test it against landing times (D05d): zone-less
    # times read as UTC (session time zone), epoch millis as UTC, dd/MM/yyyy HH:mm as
    # day-first UTC. If a shape's lag differs from the others by whole hours, the reading
    # is wrong for that shape.
    event_ts = F.coalesce(
        F.when(time_shape == "epoch_millis",
               F.timestamp_millis(F.expr("try_cast(event_time AS BIGINT)"))),
        F.when(time_shape == "epoch_seconds",
               F.timestamp_seconds(F.expr("try_cast(event_time AS DOUBLE)"))),
        F.when(t.rlike(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$"),
               F.try_to_timestamp(t, F.lit("dd/MM/yyyy HH:mm"))),
        F.expr("try_cast(event_time AS TIMESTAMP)"))
    parsed = timed.withColumn("event_ts", event_ts)
    show("D05c2", "Rows the candidate reading still cannot read, with examples",
         parsed.filter(F.col("event_ts").isNull()).groupBy("time_shape")
         .agg(F.count("*").alias("rows"), F.collect_set("event_time").alias("values")))
    lag_s = (F.unix_micros("landed_at") - F.unix_micros("event_ts")) / 1e6
    lagged = parsed.filter(F.col("event_ts").isNotNull()).withColumn("lag_s", lag_s)
    show("D05d", "File landed_at minus event_time, seconds, per shape (negative = event "
         "after landing)",
         lagged.groupBy("time_shape").agg(F.count("*").alias("rows"),F.min("lag_s").alias("min"),
                    F.percentile_approx("lag_s", 0.5).alias("p50"),
                    F.percentile_approx("lag_s", 0.95).alias("p95"),
                    F.percentile_approx("lag_s", 0.99).alias("p99"),
                    F.max("lag_s").alias("max")).orderBy("time_shape"))
    show("D05e", "Rows by lag band",
         lagged.groupBy(F.when(F.col("lag_s") < 0, "a) after landing")
                        .when(F.col("lag_s") <= 30, "b) 0-30 s")
                        .when(F.col("lag_s") <= 300, "c) 30 s-5 min")
                        .when(F.col("lag_s") <= 3600, "d) 5 min-1 h")
                        .when(F.col("lag_s") <= 86400, "e) 1 h-1 day")
                        .otherwise("f) over 1 day").alias("band"))
         .agg(F.count("*").alias("rows"), F.countDistinct("file_name").alias("files"))
         .orderBy("band"))
    show("D05f", "Range of event times", parsed.agg(F.min("event_ts"), F.max("event_ts")))

    # ---------------------------------------------- D06 identifiers and categories
    for col in ["session_id", "customer_id", "product_id"]:
        show(f"D06-{col}", f"{col}: blank and shapes",
             full.groupBy(F.when(F.col(col).isNull() | (F.trim(col) == ""), "<blank>")
                          .otherwise(shape(F.col(col))).alias("shape"))
             .count().orderBy(F.desc("count")), 15)
    show("D06a", "Sessions with more than one customer_id",
         full.filter(F.trim("session_id") != "").groupBy("session_id")
         .agg(F.countDistinct("customer_id").alias("customers"))
         .groupBy("customers").count().orderBy("customers"))
    show("D06b", "Products seen under more than one category, as written",
         full.groupBy("product_id").agg(F.countDistinct("category").alias("categories"))
         .groupBy("categories").count().orderBy("categories"))
    clean_category = F.regexp_replace(F.lower(F.trim(F.col("category"))), "&", "and")
    show("D06c", "Products under more than one category after trim, lower case, & -> and",
         full.filter(F.col("product_id").isNotNull()).groupBy("product_id")
         .agg(F.countDistinct(clean_category).alias("categories"),
              F.collect_set(clean_category).alias("seen_as"))
         .filter("categories > 1"), 20)

    by_product = (full.filter(F.col("product_id").isNotNull())
                  .groupBy("product_id", clean_category.alias("clean_category")).count())
    usual = (by_product
             .withColumn("rank", F.row_number().over(
                 Window.partitionBy("product_id").orderBy(F.desc("count"), "clean_category")))
             .filter("rank = 1")
             .select("product_id", F.col("clean_category").alias("usual_category"),
                     F.col("count").alias("usual_rows")))
    vs_usual = (full.join(usual, "product_id")
                .withColumn("matches_usual", clean_category == F.col("usual_category")))
    show("D06e", "Rows whose category differs from their product's usual (most common) "
         "category, by how the category is written",
         vs_usual.groupBy("category", "matches_usual").count()
         .orderBy("category", "matches_usual"), 40)
    show("D06f", "Share of each product's rows in its usual category (low = no clear usual)",
         usual.join(by_product.groupBy("product_id").agg(F.sum("count").alias("rows")),
                    "product_id")
         .withColumn("share", F.round(F.col("usual_rows") / F.col("rows"), 4))
         .agg(F.count("*").alias("products"), F.min("share").alias("min_share"),
              F.percentile_approx("share", 0.5).alias("median_share")))
    show("D06g", "Product ids outside the 4-digit range, by event type",
         full.filter(F.length("product_id") != 4)
         .groupBy(F.length("product_id").alias("digits"), "event_type").count()
         .orderBy("digits", "event_type"), 20)
    show("D06d", "Blank customer_id by event type (letters only, lower case)",
         full.groupBy(F.lower(F.regexp_replace(F.col("event_type"), "[^A-Za-z]", ""))
                      .alias("event_type_key"))
         .agg(F.count("*").alias("rows"),
              F.count_if(F.col("customer_id").isNull() | (F.trim("customer_id") == ""))
              .alias("blank_customer")).orderBy("event_type_key"))

    # ------------------------------------------------------- D07 categorical values
    for col in ["category", "currency", "device", "city"]:
        show(f"D07-{col}", f"{col} values as written", full.groupBy(col).count()
             .orderBy(F.desc("count")), 40)
    show("D07a", "currency by city", full.groupBy("city", "currency").count()
         .orderBy("city", "currency"), 80)

    # ---------------------------------------------------------- D08 quantity
    etype = F.lower(F.regexp_replace(F.col("event_type"), "[^A-Za-z]", ""))
    q = F.col("quantity")
    show("D08", "quantity: shape by event_type (letters only, lower case)",
         full.groupBy(etype.alias("event_type_key"),
                      F.when(q.isNull() | (F.trim(q) == ""), "blank")
                      .when(q.rlike(r"^-\d+$"), "negative integer")
                      .when(q.rlike(r"^0+$"), "zero")
                      .when(q.rlike(r"^\d+$"), "positive integer")
                      .when(q.rlike(r"^-?\d*\.\d+$"), "decimal")
                      .otherwise("other").alias("quantity_shape"))
         .agg(F.count("*").alias("rows"), F.min("quantity").alias("min_text"),
              F.max("quantity").alias("max_text"))
         .orderBy("event_type_key", "quantity_shape"), 80)
    show("D08a", "Integer quantities (0 and up): distribution by event_type",
         full.filter(q.rlike(r"^\d+$")).groupBy(etype.alias("event_type_key"))
         .agg(F.min(q.cast("int")).alias("min"),
              F.percentile_approx(q.cast("int"), 0.5).alias("median"),
              F.percentile_approx(q.cast("int"), 0.99).alias("p99"),
              F.max(q.cast("int")).alias("max")))

    # ------------------------------------------------------------ D09 unit_price
    p = F.col("unit_price")
    show("D09", "unit_price shapes",
         full.groupBy(F.when(p.isNull() | (F.trim(p) == ""), "blank")
                      .when(p.rlike(r"^-"), "negative")
                      .when(p.rlike(r"^0+(\.0+)?$"), "zero")
                      .when(p.rlike(r"^\d+(\.\d+)?$"), "positive number")
                      .otherwise("other").alias("price_shape"))
         .agg(F.count("*").alias("rows"), F.min("unit_price").alias("example"))
         .orderBy(F.desc("rows")))
    show("D09c", "unit_price 'other' shapes (digits as 9), with an example",
         full.filter(~p.rlike(r"^-?\d+(\.\d+)?$") & p.isNotNull() & (F.trim(p) != ""))
         .groupBy(F.regexp_replace(p, "[0-9]", "9").alias("price_shape"))
         .agg(F.count("*").alias("rows"), F.min("unit_price").alias("example"))
         .orderBy(F.desc("rows")))
    show("D02f", "Lines with a double quote: which field holds the comma",
         full.filter(F.col("value").contains('"'))
         .groupBy(F.col("unit_price").contains(",").alias("price_has_comma"),
                  F.col("city").contains(",").alias("city_has_comma")).count())
    priced = full.withColumn("price", F.expr("try_cast(unit_price AS DECIMAL(12,2))"))
    show("D09a", "Price by category and currency",
         priced.filter(F.col("price") > 0).groupBy("category", "currency")
         .agg(F.count("*").alias("rows"), F.min("price").alias("min"),
              F.percentile_approx("price", 0.01).alias("p01"),
              F.percentile_approx("price", 0.5).alias("median"),
              F.percentile_approx("price", 0.99).alias("p99"), F.max("price").alias("max"))
         .orderBy("category", "currency"), 80)
    show("D09b", "Same product, more than one price (per currency)",
         priced.groupBy("product_id", "currency")
         .agg(F.countDistinct("price").alias("prices"),
              F.min("price").alias("min"), F.max("price").alias("max"))
         .filter("prices > 1").orderBy(F.desc("max")), 20)

    # --------------------------------------------------------- D10 whitespace, case
    show("D10", "Values with leading or trailing spaces, per column",
         full.agg(*[F.count_if(F.col(c) != F.trim(F.col(c))).alias(c) for c in HEADER]))

    # ------------------------------------------- D11 purchases, what Finance would see
    show("D11", "Purchase-like event types per UTC day: rows, quantity, value by currency",
         priced.withColumn("event_ts", event_ts)
         .filter(etype.isin("purchase", "checkout"))
         .groupBy(F.to_date("event_ts").alias("utc_day"), "event_type", "currency")
         .agg(F.count("*").alias("rows"),
              F.sum(F.expr("try_cast(quantity AS INT)")).alias("quantity"),
              F.sum(F.col("price") * F.expr("try_cast(quantity AS INT)")).alias("value"))
         .orderBy("utc_day", "event_type", "currency"), 80)

    pairs = (full.filter(etype.isin("purchase", "checkout") & (F.trim("session_id") != ""))
             .groupBy("session_id", "product_id")
             .agg(F.count_if(etype == "checkout").alias("checkouts"),
                  F.count_if(etype == "purchase").alias("purchases")))
    show("D11b", "Session + product: checkout and purchase together, or alone",
         pairs.groupBy((F.col("checkouts") > 0).alias("has_checkout"),
                       (F.col("purchases") > 0).alias("has_purchase"))
         .count().orderBy("has_checkout", "has_purchase"))

    # ------------------------------------------------------------ D12 sessions
    show("D12", "Event types per session (keyed as in D08): sessions by funnel shape",
         full.filter(F.trim("session_id") != "").groupBy("session_id")
         .agg(F.max(etype.isin("view", "pageview", "productview").cast("int")).alias("viewed"),
              F.max(etype.isin("addtocart", "cartadd").cast("int")).alias("carted"),
              F.max(etype.isin("purchase", "checkout").cast("int")).alias("bought"))
         .groupBy("viewed", "carted", "bought").count().orderBy("viewed", "carted", "bought"))

    say("\n# diagnose.py done")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
