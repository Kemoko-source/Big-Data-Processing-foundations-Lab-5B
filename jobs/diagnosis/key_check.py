"""key_check.py: evidence for the business key (check D14), for the duplicate-safety ADR.

    ./scripts/key_check.sh <label>

Measures three candidate keys; it does not choose one.
  K1  event_id
  K2  event_id + session + event time + product + event type
  K3  every field except event_id: session, customer, product, event time, event type,
      category, quantity, price, currency, device, city
Every field is normalised first (kloudkart.normalise), so the same event written two ways
gets the same key. No key uses anything about the file (name, sequence, landing time).

Part 1 (D14a-d), one run: how many rows each key collapses, and what it does with the three
kinds of repetition in data_findings.md finding 2: (a) identical lines, (b) the same content
under different event_ids, (c) one event_id on different content.
Part 2 (D14e-g), the re-upload: the replay folder holds copies of the run's latest files
under new names; each key should give every copied row a key that already exists among the
originals, and no key that does not.

Read-only: nothing is written anywhere; the output is this script's stdout.
"""
import argparse
import sys

from pyspark.sql import functions as F

from kloudkart import normalise as N
from kloudkart.contract import HEADER
from kloudkart.feed import full_rows, read_lines
from kloudkart.session import spark_session

NULL_MARK = "<null>"


def key(*cols):
    """sha256 of the normalised fields; NULL is written as a marker so it still separates."""
    return F.sha2(F.concat_ws("\u0001", *[F.coalesce(c.cast("string"), F.lit(NULL_MARK))
                                         for c in cols]), 256)


def with_keys(df):
    n = (df.withColumn("n_event_id", N.text(F.col("event_id")))
         .withColumn("n_session", N.text(F.col("session_id")))
         .withColumn("n_customer", N.text(F.col("customer_id")))
         .withColumn("n_product", N.text(F.col("product_id")))
         .withColumn("n_time", N.event_time_utc(F.col("event_time")))
         .withColumn("n_type", N.event_type(F.col("event_type")))
         .withColumn("n_category", N.category(F.col("category")))
         .withColumn("n_quantity", F.trim(F.col("quantity")).try_cast("int"))
         .withColumn("n_price", N.price(F.col("unit_price")))
         .withColumn("n_currency", N.text(F.col("currency")))
         .withColumn("n_device", N.text(F.col("device")))
         .withColumn("n_city", N.text(F.col("city"))))
    c = F.col
    return (n.withColumn("K1", key(c("n_event_id")))
             .withColumn("K2", key(c("n_event_id"), c("n_session"), c("n_time"),
                                   c("n_product"), c("n_type")))
             .withColumn("K3", key(c("n_session"), c("n_customer"), c("n_product"), c("n_time"),
                                   c("n_type"), c("n_category"), c("n_quantity"), c("n_price"),
                                   c("n_currency"), c("n_device"), c("n_city"))))


def show(code, title, df, n=40):
    print(f"\n## {code} {title}", flush=True)
    df.show(n, truncate=False)
    sys.stdout.flush()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-folder", required=True)
    ap.add_argument("--run-seq", required=True, help="min-max: the run's files")
    ap.add_argument("--replay-folder", required=True)
    ap.add_argument("--window-seq", required=True,
                    help="min-max: the run's files the replay copied (from the replay log)")
    args = ap.parse_args()
    run_lo, run_hi = map(int, args.run_seq.split("-"))
    win_lo, win_hi = map(int, args.window_seq.split("-"))

    spark = spark_session("kloudkart-key-check")
    print(f"# key_check.py: run {args.run_folder} files {run_lo}-{run_hi}; replay "
          f"{args.replay_folder} of files {win_lo}-{win_hi}", flush=True)
    keys = ["K1", "K2", "K3"]

    run = with_keys(full_rows(read_lines(spark, args.run_folder, run_lo, run_hi))).cache()
    raw_content = F.concat_ws("\u0001", *[F.coalesce(F.col(x), F.lit(NULL_MARK))
                                          for x in HEADER if x != "event_id"])
    run = run.withColumn("raw_content", raw_content)

    # ------------------------------------------------------------- part 1: one run
    show("D14a", "Rows with something a key cannot read (NULL in a normalised field)",
         run.agg(F.count("*").alias("rows"),
                 *[F.count_if(F.col(x).isNull()).alias(x) for x in
                   ["n_event_id", "n_session", "n_time", "n_type", "n_product", "n_price"]]))

    summary = None
    for k in keys:
        per_key = (run.groupBy(k).agg(F.count("*").alias("rows"),
                                      F.countDistinct("value").alias("lines")))
        row = per_key.agg(F.lit(k).alias("key"),
                          F.sum("rows").alias("rows"),
                          F.count("*").alias("distinct_keys"),
                          (F.sum("rows") - F.count("*")).alias("rows_collapsed"),
                          (F.sum("rows") - F.sum("lines")).alias("of_which_identical_lines"))
        summary = row if summary is None else summary.unionByName(row)
    show("D14b", "Rows collapsed by each key (rows - distinct keys); the rest of the "
         "collapsed rows are not identical lines", summary.withColumn(
             "of_which_not_identical", F.col("rows_collapsed") - F.col("of_which_identical_lines")))

    # (b) groups: same raw content under 2+ event_ids
    b_groups = (run.groupBy("raw_content").agg(F.countDistinct("event_id").alias("ids"))
                .filter("ids > 1").select("raw_content"))
    b_rows = run.join(b_groups, "raw_content")
    # (c) ids: one event_id on 2+ different raw contents
    c_ids = (run.groupBy("event_id").agg(F.countDistinct("raw_content").alias("contents"))
             .filter("contents > 1").select("event_id"))
    c_rows = run.join(c_ids, "event_id")
    show("D14c", "(b) same content under different event_ids: groups each key collapses to "
         "one key; (c) one event_id on different content: ids each key merges into one key",
         b_rows.groupBy("raw_content")
         .agg(*[F.countDistinct(k).alias(k) for k in keys])
         .agg(F.count("*").alias("b_groups"),
              *[F.count_if(F.col(k) == 1).alias(f"b_collapsed_by_{k}") for k in keys])
         .crossJoin(c_rows.groupBy("event_id")
                    .agg(*[F.countDistinct(k).alias(k) for k in keys])
                    .agg(F.count("*").alias("c_ids"),
                         *[F.count_if(F.col(k) == 1).alias(f"c_merged_by_{k}") for k in keys])))
    other = run.join(b_groups, "raw_content", "left_anti")
    show("D14d", "Collapsed rows that are neither identical lines nor (b): normalisation "
         "joining rows written differently (by key)",
         other.groupBy("K3").agg(F.count("*").alias("rows"),
                                 F.countDistinct("value").alias("lines"),
                                 F.countDistinct("event_id").alias("ids"))
         .filter("lines > 1")
         .agg(F.count("*").alias("K3_groups"), F.sum("rows").alias("rows"),
              F.count_if(F.col("ids") > 1).alias("with_different_ids")))

    k3_groups = (other.groupBy("K3").agg(F.countDistinct("value").alias("lines"))
                 .filter("lines > 1").select("K3"))
    k3_rows = other.join(k3_groups, "K3")
    show("D14d2", "Inside those K3 groups: how many groups differ in each raw field "
         "(event_id included)",
         k3_rows.groupBy("K3")
         .agg(*[(F.countDistinct(F.coalesce(F.col(x), F.lit(NULL_MARK))) > 1).cast("int").alias(x)
                for x in HEADER])
         .agg(*[F.sum(x).alias(x) for x in HEADER]))
    show("D14d4", "Those K3 groups with different event_ids (b'): by normalised type, rows, "
         "extra rows, and whether the copies are in one file",
         k3_rows.groupBy("K3")
         .agg(F.countDistinct("event_id").alias("ids"), F.count("*").alias("rows"),
              F.countDistinct("file_name").alias("files"), F.first("n_type").alias("n_type"))
         .filter("ids > 1")
         .groupBy("n_type", (F.col("files") == 1).alias("one_file"))
         .agg(F.count("*").alias("groups"), F.sum("rows").alias("rows"),
              (F.sum("rows") - F.count("*")).alias("extra_rows"))
         .orderBy("n_type", "one_file"))
    show("D14d3", "Examples: the first 4 such K3 groups, raw fields",
         k3_rows.join(k3_groups.orderBy("K3").limit(4), "K3")
         .select(F.substring("K3", 1, 8).alias("K3"), "event_id", "event_time", "event_type",
                 "category", "unit_price", "quantity", "file_name")
         .orderBy("K3", "event_id"), 20)

    # ------------------------------------------------------------ part 2: replay
    window = run.filter(F.col("seq").between(win_lo, win_hi))
    replay = with_keys(full_rows(read_lines(spark, args.replay_folder))).cache()
    outside = run.filter(~F.col("seq").between(win_lo, win_hi))

    replay_lines = read_lines(spark, args.replay_folder).filter(~F.col("is_blank"))
    window_lines = read_lines(spark, args.run_folder, win_lo, win_hi).filter(~F.col("is_blank"))
    file_hash = lambda df: (df.groupBy("file_name")
                            .agg(F.sha2(F.concat_ws("\n", F.array_sort(F.collect_list("value"))),
                                        256).alias("h")))
    show("D14e", "Replay files whose lines equal an original file's lines (sorted, hashed)",
         file_hash(replay_lines).join(file_hash(window_lines).select("h").distinct()
                                      .withColumn("found", F.lit(True)), "h", "left")
         .agg(F.count("*").alias("replay_files"),
              F.count_if(F.col("found")).alias("equal_to_an_original")))

    res = None
    for k in keys:
        win_keys = window.select(k).distinct()
        rep_keys = replay.select(k).distinct()
        row = (replay.agg(F.lit(k).alias("key"), F.count("*").alias("replay_rows"))
               .crossJoin(replay.join(win_keys, k, "left_semi")
                          .agg(F.count("*").alias("rows_key_in_originals")))
               .crossJoin(rep_keys.join(win_keys, k, "left_anti")
                          .agg(F.count("*").alias("new_keys")))
               .crossJoin(win_keys.join(rep_keys, k, "left_anti")
                          .agg(F.count("*").alias("original_keys_not_replayed")))
               .crossJoin(replay.join(outside.select(k).distinct(), k, "left_semi")
                          .agg(F.count("*").alias("rows_key_also_outside_window"))))
        res = row if res is None else res.unionByName(row)
    show("D14f", "Re-upload: replayed rows whose key already exists among the originals, keys "
         "the replay would add, and replayed rows whose key also matches a row outside the "
         "replayed files", res)

    show("D14g", "Rows in the replay and in the original files",
         replay.agg(F.count("*").alias("replay_rows"))
         .crossJoin(window.agg(F.count("*").alias("original_rows"))))

    print("\n# key_check.py done", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
