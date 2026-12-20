"""listing_bench.py <folder> [<folder> ...] [--repeat N]: time the folder listing the streaming
file source does on every trigger, on each folder, N times, in one Spark driver.
Run in the Spark container with scripts/submit.sh (it needs the Spark session).

Two measures per folder, over the same entries (every entry, subfolders included):
  hadoop_listStatus  the JVM call Spark's file source uses to list a local folder (Hadoop
                     FileSystem.listStatus, which fills in each entry's length and modification
                     time); timed with one call back to Python, so the JVM work dominates.
  python_scandir     os.scandir + stat of every entry in the driver's Python, as a check from
                     outside the JVM.
Both counts are printed; they differ only if the folder changed between the two listings.
Prints one line per run and a median per folder. Read-only.
(Until 20 Dec the Python measure stat-ed only the *.csv files while the Hadoop one listed every
entry; the runs in evidence/listing/ were made that way.)
"""
import argparse
import os
import statistics
import sys
import time
from typing import NamedTuple

from kloudkart.session import spark_session


class Timing(NamedTuple):
    """One timed listing of a folder, both ways."""
    hadoop_s: float
    python_s: float
    hadoop_entries: int
    python_entries: int


def time_folder(spark, folder: str) -> Timing:
    """List the folder once through Hadoop's file system (as Spark's file source does) and once
    with os.scandir plus a stat per entry, timing each."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    path = jvm.org.apache.hadoop.fs.Path(f"file://{folder}")
    file_system = path.getFileSystem(conf)
    started = time.perf_counter()
    statuses = file_system.listStatus(path)   # inside the JVM: each entry's length and mtime
    hadoop_entries = len(statuses)             # one call back to Python, not one per entry
    hadoop_s = time.perf_counter() - started
    started = time.perf_counter()
    python_entries = 0
    with os.scandir(folder) as entries:
        for entry in entries:
            entry.stat()
            python_entries += 1
    python_s = time.perf_counter() - started
    return Timing(hadoop_s, python_s, hadoop_entries, python_entries)


def main() -> int:
    """Time --repeat listings of each folder, printing each run, then the medians."""
    parser = argparse.ArgumentParser(description="Time the streaming source's folder listing")
    parser.add_argument("folders", nargs="+", help="folders to list (container paths)")
    parser.add_argument("--repeat", type=int, default=7,
                        help="timed listings per folder (default 7)")
    args = parser.parse_args()
    missing = [folder for folder in args.folders if not os.path.isdir(folder)]
    if missing:
        parser.error(f"not a folder: {', '.join(missing)}")
    spark = spark_session("kloudkart-listing-bench")
    timings = {}   # folder -> [Timing]
    try:
        for run in range(args.repeat):
            for folder in args.folders:
                timing = time_folder(spark, folder)
                timings.setdefault(folder, []).append(timing)
                print(f"run {run} {folder}: entries hadoop={timing.hadoop_entries} "
                      f"python={timing.python_entries} "
                      f"hadoop_listStatus={timing.hadoop_s * 1000:.0f} ms "
                      f"python_scandir={timing.python_s * 1000:.0f} ms", flush=True)
    finally:
        spark.stop()
    for folder, runs in timings.items():
        print(f"median {folder}: entries={runs[0].hadoop_entries} hadoop_listStatus="
              f"{statistics.median(run.hadoop_s for run in runs) * 1000:.0f} ms python_scandir="
              f"{statistics.median(run.python_s for run in runs) * 1000:.0f} ms "
              f"(n={len(runs)})", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
