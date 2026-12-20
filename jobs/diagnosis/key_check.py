"""key_check.py: evidence for the business key (check D14), for the duplicate-safety ADR.

    ./scripts/key_check.sh <label>

Measures three candidate keys; it does not choose one.
  K1  event_id
  K2  event_id + session + event time + product + event type
  K3  every field except event_id: session, customer, product, event time, event type,
      category, quantity, price, currency, device, city
Every field is normalised first (kloudkart.normalise), so the same event written two ways
gets the same key. K3 is the job's own key (transform.k3_key), not a copy of it. No key uses
anything about the file (name, sequence, landing time). Lines are read, and header and blank
lines told apart, by the job's rule (kloudkart.feed).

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

from diagnosis.report import say, seq_range, show
from kloudkart.contract import HEADER
from kloudkart.feed import full_rows, read_lines
from kloudkart.feed_contract import KEY_SEPARATOR, NULL_MARK
from kloudkart.session import spark_session
from kloudkart.transform import business_key, k3_key, normalise_fields

KEYS = ["K1", "K2", "K3"]
EXAMPLE_GROUPS = 4     # K3 groups shown as examples in D14d3


def with_keys(df):
    """The job's normalised fields (transform.normalise_fields) and the three candidate keys;
    K3 is the job's own transform.k3_key()."""
    normalised = normalise_fields(df)
    return (normalised.withColumn("K1", business_key(F.col("n_event_id")))
            .withColumn("K2", business_key(F.col("n_event_id"), F.col("n_session"),
                                           F.col("n_time"), F.col("n_product"),
                                           F.col("n_type")))
            .withColumn("K3", k3_key()))


def file_hash(lines):
    """One hash per file of its sorted lines."""
    sorted_lines = F.concat_ws("\n", F.array_sort(F.collect_list("value")))
    return lines.groupBy("file_name").agg(F.sha2(sorted_lines, 256).alias("lines_sha256"))


def main() -> int:
    """Parse the arguments and measure the keys (D14). Exit code 0."""
    parser = argparse.ArgumentParser(description="Measure the candidate business keys (D14).")
    parser.add_argument("--run-folder", required=True, help="folder holding the run's files")
    parser.add_argument("--run-seq", required=True, type=seq_range,
                        help="min-max: the run's files")
    parser.add_argument("--replay-folder", required=True,
                        help="folder holding the re-uploaded (replay) files")
    parser.add_argument("--window-seq", required=True, type=seq_range,
                        help="min-max: the run's files the replay copied (from the replay log)")
    args = parser.parse_args()
    run_lo, run_hi = args.run_seq
    win_lo, win_hi = args.window_seq

    spark = spark_session("kloudkart-key-check")
    try:
        say(f"# key_check.py: run {args.run_folder} files {run_lo}-{run_hi}; replay "
            f"{args.replay_folder} of files {win_lo}-{win_hi}")
        run = with_keys(full_rows(read_lines(spark, args.run_folder, run_lo, run_hi))).cache()
        raw_content = F.concat_ws(KEY_SEPARATOR, *[F.coalesce(F.col(field), F.lit(NULL_MARK))
                                                   for field in HEADER if field != "event_id"])
        run = run.withColumn("raw_content", raw_content)
        check_one_run(run)
        check_replay(spark, run, args.run_folder, args.replay_folder, win_lo, win_hi)
        say("\n# key_check.py done")
    finally:
        spark.stop()
    return 0


def check_one_run(run) -> None:
    """Part 1 (D14a-d): what each key collapses within one run."""
    show("D14a", "Rows with something a key cannot read (NULL in a normalised field)",
         run.agg(F.count("*").alias("rows"),
                 *[F.count_if(F.col(field).isNull()).alias(field) for field in
                   ["n_event_id", "n_session", "n_time", "n_type", "n_product", "n_price"]]))

    summary = None
    for key_name in KEYS:
        per_key = (run.groupBy(key_name).agg(F.count("*").alias("rows"),
                                             F.countDistinct("value").alias("lines")))
        row = per_key.agg(F.lit(key_name).alias("key"),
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
         .agg(*[F.countDistinct(key_name).alias(key_name) for key_name in KEYS])
         .agg(F.count("*").alias("b_groups"),
              *[F.count_if(F.col(key_name) == 1).alias(f"b_collapsed_by_{key_name}")
                for key_name in KEYS])
         .crossJoin(c_rows.groupBy("event_id")
                    .agg(*[F.countDistinct(key_name).alias(key_name) for key_name in KEYS])
                    .agg(F.count("*").alias("c_ids"),
                         *[F.count_if(F.col(key_name) == 1).alias(f"c_merged_by_{key_name}")
                           for key_name in KEYS])))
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
         .agg(*[(F.countDistinct(F.coalesce(F.col(field), F.lit(NULL_MARK))) > 1)
                .cast("int").alias(field) for field in HEADER])
         .agg(*[F.sum(field).alias(field) for field in HEADER]))
    show("D14d3", f"Examples: the first {EXAMPLE_GROUPS} such K3 groups, raw fields",
         k3_rows.join(k3_groups.orderBy("K3").limit(EXAMPLE_GROUPS), "K3")
         .select(F.substring("K3", 1, 8).alias("K3"), "event_id", "event_time", "event_type",
                 "category", "unit_price", "quantity", "file_name")
         .orderBy("K3", "event_id"), 20)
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


def check_replay(spark, run, run_folder, replay_folder, win_lo, win_hi) -> None:
    """Part 2 (D14e-g): does each key find every replayed row among the originals?"""
    window = run.filter(F.col("seq").between(win_lo, win_hi))
    replay = with_keys(full_rows(read_lines(spark, replay_folder))).cache()
    outside = run.filter(~F.col("seq").between(win_lo, win_hi))

    replay_lines = read_lines(spark, replay_folder).filter(~F.col("is_blank"))
    window_lines = read_lines(spark, run_folder, win_lo, win_hi).filter(~F.col("is_blank"))
    show("D14e", "Replay files whose lines equal an original file's lines (sorted, hashed)",
         file_hash(replay_lines).join(file_hash(window_lines).select("lines_sha256").distinct()
                                      .withColumn("found", F.lit(True)), "lines_sha256", "left")
         .agg(F.count("*").alias("replay_files"),
              F.count_if(F.col("found")).alias("equal_to_an_original")))

    replay_summary = None
    for key_name in KEYS:
        win_keys = window.select(key_name).distinct()
        rep_keys = replay.select(key_name).distinct()
        row = (replay.agg(F.lit(key_name).alias("key"), F.count("*").alias("replay_rows"))
               .crossJoin(replay.join(win_keys, key_name, "left_semi")
                          .agg(F.count("*").alias("rows_key_in_originals")))
               .crossJoin(rep_keys.join(win_keys, key_name, "left_anti")
                          .agg(F.count("*").alias("new_keys")))
               .crossJoin(win_keys.join(rep_keys, key_name, "left_anti")
                          .agg(F.count("*").alias("original_keys_not_replayed")))
               .crossJoin(replay.join(outside.select(key_name).distinct(), key_name, "left_semi")
                          .agg(F.count("*").alias("rows_key_also_outside_window"))))
        replay_summary = row if replay_summary is None else replay_summary.unionByName(row)
    show("D14f", "Re-upload: replayed rows whose key already exists among the originals, keys "
         "the replay would add, and replayed rows whose key also matches a row outside the "
         "replayed files", replay_summary)

    show("D14g", "Rows in the replay and in the original files",
         replay.agg(F.count("*").alias("replay_rows"))
         .crossJoin(window.agg(F.count("*").alias("original_rows"))))


if __name__ == "__main__":
    sys.exit(main())
