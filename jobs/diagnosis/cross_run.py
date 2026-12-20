"""cross_run.py [folder] --runs label:min-max[,label:min-max...]: read-only check across
generator runs that share one landing folder, for data_findings.md (check D13). The folder
defaults to LANDING_DIR; one of them must be set.

    ./scripts/cross_run.sh <label> [folder] --runs dev:2-61,run1:63-461

diagnose.py looks at one run at a time (--min-seq/--max-seq). The generator seeds its feed
from the cohort name only, so a second run under the same cohort writes the same events
again with new times. This check counts how much of each run reappears in a later run:
event_ids shared, whether only event_time differs, the sequence and time shift between the
two copies, and what that is in scoreboard terms (event types) and in purchase value.

Every file is read as text lines and parsed with from_csv, as in diagnose.py; blank and
header lines are skipped by the job's own rule (kloudkart.feed), and D13e values prices with
the job's own normalise.price and quantities as the job reads them. Nothing is written
anywhere: the output is this script's stdout. Run it while the generator is stopped.
"""
import argparse
import sys

from pyspark.sql import functions as F

from diagnosis.report import event_type_key, landing_folder, say, seq_range, show
from kloudkart import normalise
from kloudkart.contract import FILE_GLOB, FILE_NAME_PATTERN, HEADER, LINE_SCHEMA, PARSE_DDL
from kloudkart.feed import is_blank_line, is_header_line
from kloudkart.feed_contract import KEY_SEPARATOR, NULL_MARK
from kloudkart.session import spark_session

PLAIN_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"   # the shape D13d compares (both copies written so)
SHIFT_EXAMPLES = 20                         # sequence shifts shown in D13c


def parse_runs(text: str):
    """argparse type: 'dev:2-61,run1:63-461' -> [('dev', 2, 61), ('run1', 63, 461)]"""
    runs = []
    for part in text.split(","):
        label, separator, seq_text = part.partition(":")
        if not separator or not label.strip():
            raise argparse.ArgumentTypeError(f"'{part}' is not label:min-max, e.g. run1:63-461")
        first_seq, last_seq = seq_range(seq_text)
        runs.append((label.strip(), first_seq, last_seq))
    return runs


def read_rows(spark, folder, runs):
    """Data lines of the runs' files, parsed, with their run's label and order (0 = oldest)."""
    seq = F.regexp_extract(F.col("file_name"), FILE_NAME_PATTERN, 1).cast("int")
    run = F.lit(None).cast("string")
    order = F.lit(None).cast("int")
    for position, (label, first_seq, last_seq) in enumerate(runs):
        run = F.when(seq.between(first_seq, last_seq), F.lit(label)).otherwise(run)
        order = F.when(seq.between(first_seq, last_seq), F.lit(position)).otherwise(order)

    return (spark.read.schema(LINE_SCHEMA).text(f"{folder}/{FILE_GLOB}")
            .select("value", F.col("_metadata.file_name").alias("file_name"))
            .filter(~is_header_line(F.col("value")) & ~is_blank_line(F.col("value")))
            .withColumn("seq", seq)
            .withColumn("run", run)
            .withColumn("run_order", order)
            .filter(F.col("run").isNotNull())
            .withColumn("f", F.from_csv(F.col("value"), PARSE_DDL, {"mode": "PERMISSIVE"}))
            .select("run", "run_order", "seq", "value", "f.*")
            .withColumn("type_key", event_type_key(F.col("event_type")))
            .cache())


def check_run_sizes(rows) -> None:
    """D13a: data lines, lines with an event_id and distinct event_ids, per run."""
    show("D13a", "Data lines per run (all lines, and lines with an event_id)",
         rows.groupBy("run_order", "run")
         .agg(F.count("*").alias("data_lines"),
              F.count_if(F.trim(F.coalesce(F.col("event_id"), F.lit(""))) != "")
              .alias("with_event_id"),
              F.countDistinct("event_id").alias("distinct_event_ids"),
              F.min("seq").alias("first_seq"), F.max("seq").alias("last_seq"))
         .orderBy("run_order"))


def check_shared_events(rows) -> None:
    """D13b-e: rows of a later run whose event_id an earlier run already has."""
    no_time = [field for field in HEADER if field not in ("event_id", "event_time")]
    content = F.concat_ws(KEY_SEPARATOR, *[F.coalesce(F.col(field), F.lit(NULL_MARK))
                                           for field in no_time])
    earlier_side = rows.filter(F.col("event_id").isNotNull()).select(
        F.col("run").alias("run_a"), F.col("run_order").alias("order_a"),
        F.col("seq").alias("seq_a"), "event_id",
        F.col("event_time").alias("time_a"), content.alias("content_a"))
    later_side = rows.filter(F.col("event_id").isNotNull()).select(
        F.col("run").alias("run_b"), F.col("run_order").alias("order_b"),
        F.col("seq").alias("seq_b"), "event_id", "type_key",
        F.col("event_time").alias("time_b"), content.alias("content_b"),
        F.col("quantity").alias("qty_b"), F.col("unit_price").alias("price_b"),
        F.col("currency").alias("currency_b"))
    pairs = (earlier_side.join(later_side, "event_id").filter(F.col("order_a") < F.col("order_b"))
             .withColumn("same_apart_from_time", F.col("content_a") == F.col("content_b"))
             .withColumn("same_time_text", F.col("time_a") == F.col("time_b"))
             .withColumn("seq_shift", F.col("seq_b") - F.col("seq_a"))
             .cache())

    # Rows of a later run, counted once each (a join counts pairs: an id twice in each run
    # gives four). A row counts if an earlier run has its event_id, and as "same apart from
    # time" if an earlier run has that event_id with the same content.
    earlier = earlier_side.select("event_id", "order_a", "content_a")
    later_shared = later_side.join(earlier, (later_side.event_id == earlier.event_id)
                                   & (earlier.order_a < later_side.order_b), "left_semi")
    later_same = later_side.join(earlier, (later_side.event_id == earlier.event_id)
                                 & (earlier.order_a < later_side.order_b)
                                 & (earlier.content_a == later_side.content_b), "left_semi")
    show("D13b", "Rows of a later run whose event_id is already in an earlier run "
         "(rows counted once each)",
         later_shared.groupBy("run_b").agg(F.count("*").alias("rows_shared_id"))
         .join(later_same.groupBy("run_b").agg(F.count("*").alias("rows_same_apart_from_time")),
               "run_b", "left")
         .orderBy("run_b"))
    show("D13b2", "The same, as id pairs between runs (a join: an id repeated in both runs "
         "counts more than once)",
         pairs.groupBy("run_a", "run_b")
         .agg(F.count("*").alias("pairs"),
              F.countDistinct("event_id").alias("event_ids"),
              F.count_if("same_apart_from_time").alias("same_apart_from_time"),
              F.count_if("same_time_text").alias("event_time_text_equal"))
         .orderBy("run_a", "run_b"))

    show("D13c", "Sequence shift between the two copies (a single value = the run restarted)",
         pairs.groupBy("run_a", "run_b", "seq_shift").count()
         .orderBy("run_a", "run_b", F.desc("count")), SHIFT_EXAMPLES)

    shift_s = (F.unix_timestamp(F.try_to_timestamp("time_b", F.lit(PLAIN_TIME_FORMAT)))
               - F.unix_timestamp(F.try_to_timestamp("time_a", F.lit(PLAIN_TIME_FORMAT))))
    show("D13d", f"event_time shift between the copies, seconds (both written "
         f"{PLAIN_TIME_FORMAT})",
         pairs.withColumn("shift_s", shift_s).filter(F.col("shift_s").isNotNull())
         .groupBy("run_a", "run_b")
         .agg(F.count("*").alias("pairs"), F.min("shift_s").alias("min"),
              F.percentile_approx("shift_s", 0.5).alias("median"),
              F.max("shift_s").alias("max")))

    show("D13e", "Shared rows in the later run by event type (what a scoreboard would "
         "count twice), with quantity and value by currency; rows counted once each",
         later_same
         .withColumn("qty", F.trim(F.col("qty_b")).try_cast("int"))     # as the job reads it
         .withColumn("price", normalise.price(F.col("price_b")))            # the job's rule
         .groupBy("run_b", "type_key", "currency_b")
         .agg(F.count("*").alias("rows"), F.sum("qty").alias("quantity"),
              F.round(F.sum(F.col("qty") * F.col("price")), 2).alias("value"))
         .orderBy("run_b", "type_key", "currency_b"))


def main() -> int:
    """Parse the arguments, run D13a-D13e. Exit code 0."""
    parser = argparse.ArgumentParser(description="Events shared between generator runs (D13).")
    parser.add_argument("folder", nargs="?", help="feed folder (default: LANDING_DIR)")
    parser.add_argument("--runs", required=True, type=parse_runs,
                        help="label:min_seq-max_seq, comma-separated, oldest run first")
    args = parser.parse_args()
    folder = landing_folder(args.folder)
    spark = spark_session("kloudkart-cross-run")
    try:
        say(f"# cross_run.py on {folder}/{FILE_GLOB}, runs {args.runs}")
        rows = read_rows(spark, folder, args.runs)
        check_run_sizes(rows)
        check_shared_events(rows)
        say("\n# cross_run.py done")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
