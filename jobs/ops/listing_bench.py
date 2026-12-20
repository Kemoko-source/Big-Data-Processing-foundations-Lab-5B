"""listing_bench.py <folder> [<folder> ...] [--repeat N]: time the folder listing the streaming
file source does on every trigger, on each folder, N times, in one Spark driver.

Two measures per folder:
  hadoop_listStatus  the JVM call Spark's file source uses to list a local folder (Hadoop
                     FileSystem.listStatus, which fills in each entry's length and modification
                     time); timed with one call back to Python, so the JVM work dominates.
                     Counts every entry, subfolders included (landing/ has two).
  python_scandir     os.scandir + stat in the driver's Python, as a check from outside the JVM
Prints one line per run and a median per folder. Read-only.
"""
import argparse
import os
import statistics
import time

from kloudkart.session import spark_session


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("folders", nargs="+")
    parser.add_argument("--repeat", type=int, default=7)
    args = parser.parse_args()
    spark = spark_session("kloudkart-listing-bench")
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    timings = {}   # folder -> [(hadoop seconds, python seconds, files listed)]
    for run in range(args.repeat):
        for folder in args.folders:
            path = jvm.org.apache.hadoop.fs.Path(f"file://{folder}")
            fs = path.getFileSystem(conf)
            started = time.perf_counter()
            statuses = fs.listStatus(path)      # inside the JVM: each file's length and mtime
            files_listed = len(statuses)         # one call back to Python, not one per file
            hadoop_s = time.perf_counter() - started
            started = time.perf_counter()
            with os.scandir(folder) as entries:
                for entry in entries:
                    if entry.is_file() and entry.name.endswith(".csv"):
                        entry.stat()
            python_s = time.perf_counter() - started
            timings.setdefault(folder, []).append((hadoop_s, python_s, files_listed))
            print(f"run {run} {folder}: files={files_listed} hadoop_listStatus={hadoop_s * 1000:.0f} ms "
                  f"python_scandir={python_s * 1000:.0f} ms", flush=True)
    for folder, runs in timings.items():
        print(f"median {folder}: files={runs[0][2]} hadoop_listStatus="
              f"{statistics.median(r[0] for r in runs) * 1000:.0f} ms python_scandir="
              f"{statistics.median(r[1] for r in runs) * 1000:.0f} ms (n={len(runs)})", flush=True)


if __name__ == "__main__":
    main()
